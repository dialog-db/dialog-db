use crate::Cardinality;
use crate::Claim;
use crate::attribute::Relation;
use crate::attribute::layer::by_place;
use crate::attribute::query::pipelined;
use crate::corpus::{Constrained, CorpusRelation, Selector, decode_value};
use crate::environment::Environment;
use crate::formula::number::Numeric;
#[cfg(feature = "trace-hydration")]
use crate::hydration;
use crate::matching::{Asked, Reach, by_places, reads_several};
use crate::proposition::slots::Slot;
use crate::query::Application;
use crate::query::Output;
use crate::schema::estimate_cost;
use crate::selection::{Match, Part, Scanned, Selection, Standing};
use crate::type_system::{Primitive, Type as Kind};
use crate::types::{Any, Record};
use crate::{
    Entity, EvaluationError, Field, Parameters, Requirement, Schema, Term, Type, Value, try_stream,
};
use dialog_capability::Provider;
use dialog_corpus::history::Edition;
use dialog_corpus::{
    CheckedRow, DialogCorpusError, Fact, FactView, Layered, Select, SelectIn, ValueDataType,
    memory_layer,
};
use serde::{Deserialize, Serialize};
use std::fmt::Display;
use std::fmt::{Formatter, Result as FmtResult};
use std::pin::Pin;

/// A scan's binding policy ([`AttributeQueryAll::placement`]).
pub(crate) struct Placement {
    /// Whether rows may be bound in place: not when the attribute is
    /// refined, as a refinement is checked against the materialized
    /// attribute.
    in_place: bool,
    the: Option<Kind>,
    of: Option<Kind>,
    is: Option<Kind>,
    /// The value `is` is pinned to under a sized float
    /// ([`resolved_value`]), read once for the scan.
    pub(crate) pinned: Option<Value>,
    the_admitted: bool,
    of_admitted: bool,
}

/// How [`AttributeQueryAll::place`] binds a scanned row.
pub(crate) enum Placed {
    /// In place, checked, with the standing the scan read from it, and
    /// the value as the scan's kind reads it when that is not the stored
    /// value (a natural read as a float): the one part hydrated.
    InPlace(CheckedRow, Option<(Edition, [u8; 32])>, Option<Value>),
    /// Eagerly, as main binds it.
    Eager(FactView),
    /// Not at all: its stored bytes are corrupt, or its value is not one
    /// the scan's kind reads.
    Corrupt,
}

/// What a read binds a `cause` term to, for every claim: 32 zero bytes.
///
/// Facts carry no cause. The term stays because it is part of the stored
/// spelling of an attribute premise (`"cause"`, see
/// [`proposition`](crate::proposition)): a rule stored with one must read
/// back, hash to the identity it was stored under, and answer as it did,
/// and before facts lost their cause every claim read as these bytes.
pub(crate) const CAUSE: [u8; 32] = [0; 32];

/// Base EAV scan query that yields all matching facts.
///
/// Represents a query against the fact store in the form
/// `(the, of, is, cause)` where each position is a [`Term`]: either a
/// constant that constrains the lookup or a variable that will be bound
/// by the results. All matches are yielded without cardinality filtering.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct AttributeQueryAll {
    /// The relation identifier (e.g., "person/name")
    the: Term<Relation>,
    /// The entity
    of: Term<Entity>,
    /// The value
    is: Term<Any>,
    /// The cause/provenance
    cause: Term<Vec<u8>>,
    /// The layer the facts are read from (`in:`), and a `deduced:` term
    /// that is a variable. A constant layer reads one layer, a named
    /// variable reads every layer and binds the one each row came from,
    /// blank reads every layer. Boxed, and `None` for a scan with the
    /// blank layer every read without `in:` carries and no variable
    /// `deduced:`, so the common scan stays the size it was before
    /// layers: a scan is cloned into every plan and every evaluation's
    /// state.
    extent: Option<Box<boxed_layer::Extent>>,
    /// Whether the rows read were deduced (`deduced:`): a constant
    /// `true` reads deduced facts only, `false` written facts only, a
    /// named variable both and binds which each row is, blank both. A
    /// byte beside `ranged`, so a scan is no larger for it; a variable
    /// is held in [`extent`](Self::extent). A scan reads written facts
    /// alone, so it reads nothing under `true` and binds `false`; the
    /// read of a relation some rule deduces into gathers the deduced
    /// facts beside it (see
    /// [`DynamicAttributeQuery`](super::DynamicAttributeQuery)).
    deduced: boxed_layer::Deduced,
    /// Internal handle for claim storage.
    source: Term<Record>,
    /// Whether a comparison of the same rule filters each row, so that the
    /// interval of `is` is free to narrow how this scan reads. Only a planner
    /// that saw the comparison sets it, with [`ranged`](Self::ranged). An
    /// interval without it keeps the meaning it has with no comparison.
    ranged: bool,
    /// Whether a number is bound as it is stored rather than as the type of
    /// `is` reads it, set with [`holding_stored`](Self::holding_stored). The type
    /// decides which rows are read, and which one an election picks, either
    /// way.
    stored: bool,
    /// Whether the evaluation reads more of each entity this scan finds, as a
    /// concept's other fields are read. What an entity has lies together, so
    /// a cell this scan looks up is then best looked up there. Set by the
    /// conjunction that evaluates the scan, with [`followed`](Self::followed).
    followed: bool,
}

/// A scan as it is read and written: its terms, `in` always, `deduced`
/// when it is not the plain blank. `ranged` and `followed` are the planner's,
/// and not carried.
#[derive(Serialize)]
#[serde(rename = "AttributeQueryAll")]
struct Spelled<'a> {
    the: &'a Term<Relation>,
    of: &'a Term<Entity>,
    is: &'a Term<Any>,
    cause: &'a Term<Vec<u8>>,
    layer: &'a Term<Entity>,
    #[serde(skip_serializing_if = "boxed_layer::plain_blank")]
    deduced: &'a Term<bool>,
    source: &'a Term<Record>,
}

/// A scan as [`Spelled`] reads back.
#[derive(Deserialize)]
#[serde(rename = "AttributeQueryAll")]
struct Read {
    the: Term<Relation>,
    of: Term<Entity>,
    is: Term<Any>,
    cause: Term<Vec<u8>>,
    layer: Term<Entity>,
    #[serde(default = "Term::blank")]
    deduced: Term<bool>,
    source: Term<Record>,
}

impl Serialize for AttributeQueryAll {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        Spelled {
            the: &self.the,
            of: &self.of,
            is: &self.is,
            cause: &self.cause,
            layer: self.layer(),
            deduced: self.deduced(),
            source: &self.source,
        }
        .serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for AttributeQueryAll {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let read = Read::deserialize(deserializer)?;
        let (extent, deduced) = boxed_layer::extent(read.layer, read.deduced);
        Ok(Self {
            the: read.the,
            of: read.of,
            is: read.is,
            cause: read.cause,
            extent,
            deduced,
            source: read.source,
            ranged: false,
            stored: false,
            followed: false,
        })
    }
}

impl AttributeQueryAll {
    /// Whether `other` reads what this query reads, bound as it binds:
    /// every term and the layer alike. The handle each query stores its
    /// claim under is minted per query, so two queries written alike
    /// differ in it alone.
    pub(crate) fn reads_as(&self, other: &Self) -> bool {
        self.the == other.the
            && self.of == other.of
            && self.is == other.is
            && self.cause == other.cause
            && self.layer() == other.layer()
            && self.deduced() == other.deduced()
            && self.ranged == other.ranged
    }

    /// Create a new attribute query.
    ///
    /// The associative layer is scalar: a fact either exists or the
    /// row is filtered. Set-widening (`Absent` on miss) is a
    /// semantic-layer construct realized by
    /// [`OptionalAttributeQuery`](crate::optional::OptionalAttributeQuery), so a `Nothing` bit
    /// on the `is` term's kind is meaningless here and is stripped.
    pub fn new(the: Term<Relation>, of: Term<Entity>, is: Term<Any>, cause: Term<Vec<u8>>) -> Self {
        Self::with_source(the, of, is, cause, Term::<Record>::unique())
    }

    /// The scan a resolved query reads, to be turned into its selector.
    ///
    /// Its claim is never cited, so it takes a blank source rather than
    /// minting a unique one: a query resolves one of these per row.
    pub(crate) fn lookup(
        the: Term<Relation>,
        of: Term<Entity>,
        is: Term<Any>,
        cause: Term<Vec<u8>>,
    ) -> Self {
        Self::with_source(the, of, is, cause, Term::blank())
    }

    fn with_source(
        the: Term<Relation>,
        of: Term<Entity>,
        is: Term<Any>,
        cause: Term<Vec<u8>>,
        source: Term<Record>,
    ) -> Self {
        let is = match (is.name(), is.kind()) {
            (Some(name), Some(kind)) if kind.is_optional() => {
                Term::<Any>::typed_var(name.to_string(), kind.required())
            }
            _ => is,
        };
        Self {
            the,
            of,
            is,
            cause,
            extent: None,
            deduced: boxed_layer::Deduced::Blank,
            source,
            ranged: false,
            stored: false,
            followed: false,
        }
    }

    /// This scan over `layer` (`in:`). See the field.
    pub fn with_layer(mut self, layer: Term<Entity>) -> Self {
        self.extent = match self.deduced {
            // A variable `deduced:` is held beside the layer.
            boxed_layer::Deduced::Named => boxed_layer::extent(layer, self.deduced().clone()).0,
            _ => boxed_layer::layered(layer),
        };
        self
    }

    /// The layer term (`in:`).
    pub fn layer(&self) -> &Term<Entity> {
        self.extent
            .as_deref()
            .map_or(&*boxed_layer::BLANK, |extent| &extent.layer)
    }

    /// This read asking whether its rows were deduced (`deduced:`). See
    /// the field.
    pub fn with_deduced(mut self, deduced: Term<bool>) -> Self {
        let tag = boxed_layer::Deduced::of(&deduced);
        if tag == boxed_layer::Deduced::Named || self.deduced == boxed_layer::Deduced::Named {
            (self.extent, self.deduced) = boxed_layer::extent(self.layer().clone(), deduced);
        } else {
            // Blank or a constant: a byte, and the layer stays as held.
            self.deduced = tag;
        }
        self
    }

    /// The `deduced:` term: blank for a read that does not ask.
    pub fn deduced(&self) -> &Term<bool> {
        self.deduced.term(self.extent.as_deref())
    }

    /// Whether this read takes written facts alone (`deduced: false`):
    /// the scan a concept reads its stored claims by.
    pub(crate) fn written_only(&self) -> bool {
        self.deduced == boxed_layer::Deduced::Written
    }

    /// Whether this scan can yield no row at all: under `deduced: true`,
    /// as a scan reads written facts, and under a `cause` that is not
    /// every claim's ([`CAUSE`]), as no claim has another.
    pub(crate) fn matches_none(&self) -> bool {
        self.deduced == boxed_layer::Deduced::Inferred
            || matches!(&self.cause, Term::Constant(cause)
                if !matches!(cause, Value::Bytes(bytes) if *bytes == CAUSE))
    }

    /// Bind `deduced:`, when it names a variable, to `false`: a scanned
    /// row was written.
    fn bind_written(&self, candidate: &mut Match) -> Result<(), EvaluationError> {
        if let Some(term) = self.named_deduced()
            && let Some(name) = term.shared_name()
        {
            candidate.bind_variable(name, term.binding_kind(), Value::Boolean(false))?;
        }
        Ok(())
    }

    /// The `deduced:` term when it is neither blank nor a constant.
    fn named_deduced(&self) -> Option<&Term<bool>> {
        match self.deduced {
            boxed_layer::Deduced::Named => self.extent.as_deref().map(|extent| &extent.deduced),
            _ => None,
        }
    }

    /// The layer term when the scan holds one other than the blank.
    fn held_layer(&self) -> Option<&Term<Entity>> {
        self.extent.as_deref().map(|extent| &extent.layer)
    }

    /// Whether this scan binds each row's layer to a named variable: a
    /// read that asks which layer a row came from, and so reads the same
    /// cell on two layers as two rows.
    pub(crate) fn binds_layer(&self) -> bool {
        self.bound_layer().is_some()
    }

    /// Whether this scan answers a fact once for each layer that holds it
    /// ([`each_place`](crate::attribute::layer::each_place)).
    pub(crate) fn by_place(&self) -> bool {
        self.held_layer().is_some_and(by_place)
    }

    /// The named layer term a scan that [binds each row's
    /// layer](Self::binds_layer) binds it to: the variable a row's `in`
    /// is read back from.
    pub(crate) fn bound_layer(&self) -> Option<&Term<Entity>> {
        self.held_layer().filter(|layer| layer.name().is_some())
    }

    /// The layer term a cardinality-one read elects within: the constant
    /// it names, or the variable it binds each row's layer to. `None` for
    /// a read that names no layer, which elects across every layer.
    pub(crate) fn elected_layer(&self) -> Option<&Term<Entity>> {
        self.held_layer()
            .filter(|layer| layer.is_constant() || layer.name().is_some())
    }

    /// The one layer this scan reads, when it names one (`in:` a
    /// constant): what a row read by it binds `in` to, the selector
    /// having read that layer alone.
    pub(crate) fn pinned_layer(&self) -> Option<&Entity> {
        match self.held_layer() {
            Some(Term::Constant(Value::Entity(layer))) => Some(layer),
            _ => None,
        }
    }

    /// Get the 'the' (attribute) term.
    pub fn the(&self) -> &Term<Relation> {
        &self.the
    }

    /// Get the 'of' (entity) term.
    pub fn of(&self) -> &Term<Entity> {
        &self.of
    }

    /// Get the 'is' (value) parameter.
    pub fn is(&self) -> &Term<Any> {
        &self.is
    }

    /// Return a copy of this query with the `is` term's type
    /// narrowed to `kind`. The planner uses this to stamp the
    /// rule-inferred kind onto the value variable before evaluation;
    /// `the`/`of`/`cause` are fixed. A non-variable `is` (a constant)
    /// is left unchanged.
    pub(crate) fn with_type(self, kind: Kind) -> Self {
        let is = match self.is.name() {
            Some(name) => Term::<Any>::typed_var(name.to_string(), kind),
            None => self.is,
        };
        Self { is, ..self }
    }

    /// The value term as a row binds it: with no type where a number is
    /// bound [as it is stored](Self::holding_stored).
    pub(crate) fn bound_is(&self) -> Term<Any> {
        match self.is.name() {
            Some(name) if self.stored => Term::<Any>::var(name),
            _ => self.is.clone(),
        }
    }

    /// Return a copy that binds a number as it is stored, for a reader that
    /// reads it through the type itself. It reads and elects among the rows
    /// this scan does: a claim its type does not read takes no part.
    pub(crate) fn holding_stored(self) -> Self {
        Self {
            stored: true,
            ..self
        }
    }

    /// This scan, marked as one whose entities the evaluation reads more of.
    /// See the field of the same name.
    pub(crate) fn followed(self) -> Self {
        Self {
            followed: true,
            ..self
        }
    }

    /// Whether the evaluation reads more of each entity this scan finds.
    pub(crate) fn is_followed(&self) -> bool {
        self.followed
    }

    /// This scan, marked as one whose interval a comparison of the same rule
    /// proved, which filters each row. See the field of the same name.
    pub(crate) fn ranged(self) -> Self {
        Self {
            ranged: true,
            ..self
        }
    }

    /// Whether this scan reads a range its rows are checked against:
    /// one it is marked [`ranged`](Self::ranged) for, or a value pinned
    /// under a sized float ([`resolved_value`]), which is the interval of
    /// stored numbers that read as the value.
    pub(crate) fn is_ranged(&self) -> bool {
        self.ranged || pins(&self.is)
    }

    /// Whether this scan's value is pinned under a sized float
    /// ([`resolved_value`]), which its own [`admit`](Self::admit) checks.
    pub(crate) fn pins_value(&self) -> bool {
        pins(&self.is)
    }

    /// Return a copy with the `the`/`of` variable terms carrying
    /// the given kinds. The planner stamps what rule-level
    /// inference proved about the attribute and entity variables —
    /// in particular prefix refinements, which the selector
    /// conversion turns into index-range bounds. Constants and
    /// `None` kinds are left unchanged.
    pub(crate) fn with_subject_kinds(self, the: Option<Kind>, of: Option<Kind>) -> Self {
        let the = match the {
            Some(kind) => self.the.with_kind(kind),
            None => self.the,
        };
        let of = match of {
            Some(kind) => self.of.with_kind(kind),
            None => self.of,
        };
        Self { the, of, ..self }
    }

    /// Get the 'cause' term. Every claim binds it to 32 zero bytes.
    pub fn cause(&self) -> &Term<Vec<u8>> {
        &self.cause
    }

    /// Get the source term (internal claim handle).
    pub fn source(&self) -> &Term<Record> {
        &self.source
    }

    /// Map `Term<Relation>` to `Term<CorpusRelation>`.
    pub fn attribute(&self) -> Term<CorpusRelation> {
        match &self.the {
            Term::Constant(value) => Term::Constant(value.clone()),
            Term::Variable {
                name: Some(name), ..
            } => Term::var(name.clone()),
            Term::Variable { name: None, .. } => Term::blank(),
        }
    }

    /// Merge a matched fact into a match: store the claim and bind
    /// the/of/is/cause values to the corresponding terms.
    ///
    /// Takes the fact by value: its fields move into the cited
    /// claim, and each slot is bound by name, so a row pays for one
    /// copy of each bound value and none of the terms' names.
    ///
    /// `layer` is where the row was read from, `None` for the primary.
    /// It is bound, and so cloned, only by a scan naming `in` with a
    /// variable; any other scan never looks at it.
    pub(crate) fn merge(
        &self,
        candidate: &mut Match,
        fact: Fact,
        version: Option<(Edition, [u8; 32])>,
        layer: Option<&Entity>,
    ) -> Result<(), EvaluationError> {
        let claim = Claim::from(fact);
        let standing = Standing::new(version).within(layer);
        self.bind_claim(candidate, &claim, layer)?;
        candidate.cite_owned(&self.source, claim);
        // The fact's standing is cited once, under the variable its
        // value bound when the scan names one, so a value derived from
        // it stands as it does; under the scan's own source otherwise.
        match self.is.shared_name() {
            Some(name) => candidate.cite_variable_standing(name, standing),
            None => candidate.cite_standing(&self.source, standing),
        }
        Ok(())
    }

    /// The bindings a row this scan read `claim` into holds: what
    /// [`merge`](Self::merge) binds, without the claim it cites.
    /// `None` for a scan that binds each row's layer, which a claim
    /// does not carry.
    pub(crate) fn bindings(&self, claim: &Claim) -> Option<Match> {
        if self.binds_layer() {
            return None;
        }
        let mut row = Match::new();
        self.bind_claim(&mut row, claim, None).ok()?;
        Some(row)
    }

    /// Bind the `the`, `of`, `is` and `cause` of `claim`, and the
    /// layer it was read from where the scan binds it, to this scan's
    /// named terms.
    fn bind_claim(
        &self,
        candidate: &mut Match,
        claim: &Claim,
        layer: Option<&Entity>,
    ) -> Result<(), EvaluationError> {
        // A slot for each of `the`, `of`, `is` and `cause`, and one for
        // `in` only when the scan binds it: a row's bindings are reserved
        // per row, so a scan without `in:` reserves what it did before.
        let binds = self
            .held_layer()
            .and_then(|term| term.shared_name().map(|name| (term, name)));
        candidate.reserve(4 + usize::from(binds.is_some()));
        // The layer a row was read from lives only in this binding.
        if let Some((term, name)) = binds {
            let layer = layer.cloned().unwrap_or_else(memory_layer);
            candidate.bind_variable(name, term.binding_kind(), Value::Entity(layer))?;
        }
        if let Some(name) = self.the.shared_name() {
            candidate.bind_variable(name, self.the.binding_kind(), Value::from(claim.the()))?;
        }
        if let Some(name) = self.of.shared_name() {
            candidate.bind_variable(
                name,
                self.of.binding_kind(),
                Value::Entity(claim.of().clone()),
            )?;
        }
        if let Some(name) = self.is.shared_name() {
            let kind = match self.stored {
                true => None,
                false => self.is.kind(),
            };
            candidate.bind_variable(name, kind, claim.is().clone())?;
        }
        if let Some(name) = self.cause.shared_name() {
            candidate.bind_variable(name, self.cause.binding_kind(), Value::Bytes(CAUSE.into()))?;
        }
        self.bind_written(candidate)
    }

    /// True when the row pins one of this scan's named parameters to
    /// [`Binding::Absent`](crate::Binding::Absent). A scalar lookup
    /// demands present values in every slot, so such a row can match
    /// nothing: a positive premise filters it, and a negated premise
    /// passes it (the inner query has no rows). By the time a row
    /// reaches the associative layer, an Absent binding means "known
    /// to have no value", produced upstream by a
    /// [`OptionalAttributeQuery`](crate::optional::OptionalAttributeQuery) left-join.
    pub(crate) fn absent_blocked(&self, base: &Match) -> bool {
        let absent = |name: Option<&str>| name.is_some_and(|name| base.absent(name));
        absent(self.the.name())
            || absent(self.of.name())
            || absent(self.is.name())
            || absent(self.cause.name())
            || absent(self.layer().name())
            || absent(self.named_deduced().and_then(Term::name))
    }

    /// The slots of this read that take values of one type (see
    /// [`slots`](crate::proposition::slots)).
    pub(crate) fn each_slot<'a>(&'a self, visit: &mut dyn FnMut(Slot<'a>)) {
        let AttributeQueryAll {
            the,
            of,
            // Any value.
            is: _,
            cause,
            // The layer and the `deduced:` term, read by their accessors.
            extent: _,
            deduced: _,
            // The name the read's claims are cited under.
            source: _,
            ranged: _,
            stored: _,
            followed: _,
        } = self;
        visit(Slot::new("the", ValueDataType::Symbol, the));
        visit(Slot::new("of", ValueDataType::Entity, of));
        visit(Slot::new("cause", ValueDataType::Bytes, cause));
        visit(Slot::new("in", ValueDataType::Entity, self.layer()));
        visit(Slot::new("deduced", ValueDataType::Boolean, self.deduced()));
    }

    /// How this scan binds the rows it reads, decided once per scan: a
    /// term's kind is built each time it is asked for, and a refined one
    /// (a range) allocates.
    pub(crate) fn placement(&self) -> Placement {
        // Whether a kind admits every value of a part's type, so binding
        // the part need not read it: an attribute is a symbol, an entity an
        // entity.
        let admits = |kind: &Option<Kind>, stored: Type| match kind {
            None => true,
            Some(Kind::Primitive(primitive)) => primitive.contains(stored),
            Some(_) => false,
        };
        let the = self.the.binding_kind();
        let of = self.of.binding_kind();
        let is = read_kind(&self.is);
        Placement {
            in_place: !self
                .the
                .kind()
                .is_some_and(|kind| kind.refinement().is_some()),
            the_admitted: admits(&the, Type::Symbol),
            of_admitted: admits(&of, Type::Entity),
            the,
            of,
            pinned: is.as_ref().and_then(Kind::pinned),
            is,
        }
    }

    /// How a scanned row is bound: in place ([`Self::merge_scanned`]) when
    /// the scan's kinds admit the row as it is
    /// stored, without reading its value through another type's view or
    /// checking a refinement; eagerly, as main binds it, otherwise. A row
    /// bound in place is checked once, and a corrupt one is passed over as
    /// main passes it over.
    pub(crate) fn place(
        &self,
        placement: &Placement,
        base: &Match,
        row: FactView,
    ) -> Result<Placed, DialogCorpusError> {
        if !placement.in_place || base.binds_eagerly() {
            #[cfg(feature = "trace-hydration")]
            hydration::here("eager: refined attribute or eager rows");
            return Ok(Placed::Eager(row));
        }
        // The value as the scan's kind reads it, when that differs from the
        // stored value; `None` when the stored value is what it reads.
        let mut viewed = None;
        match &placement.is {
            None => {}
            // The key records the stored type; only the number band, which
            // does not record which number wrote it, and the composite one,
            // which does not record a map, a tuple or a list, are read to
            // tell.
            Some(kind @ Kind::Primitive(primitive)) => {
                // A stored decimal under a kind that reads numbers only as
                // decimals or integers is read through the view, which
                // omits one past the place limit, a peer's (#1159).
                let decimal_only = !primitive.contains(Type::Float);
                let admitted = match row.stored_type().map(Type::storage) {
                    Some(Type::Decimal) if decimal_only => false,
                    Some(Type::Composite) if primitive.includes(Type::Composite.into()) => true,
                    Some(stored) if !matches!(stored, Type::Number | Type::Composite) => {
                        primitive.contains(stored)
                    }
                    _ => row.value_view().map_or(true, |view| {
                        primitive.contains(view.data_type())
                            && !(decimal_only
                                && matches!(
                                    &view,
                                    dialog_corpus::ValueView::Decimal(n)
                                        if n.exceeds_decimal_places()
                                ))
                    }),
                };
                if !admitted {
                    // A number the kind reads through its view (a natural
                    // as a float): hydrate the value alone, read through
                    // it, and keep the rest of the row in place. A value
                    // the kind does not read is passed over, as `admit`
                    // passes it over.
                    let Ok(value) = row.value() else {
                        #[cfg(feature = "trace-hydration")]
                        hydration::here("eager: value does not decode");
                        return Ok(Placed::Eager(row));
                    };
                    #[cfg(feature = "trace-hydration")]
                    hydration::here("is (read through the kind's view)");
                    match kind.view(value) {
                        Some(_) if self.stored => {}
                        Some(value) => viewed = Some(value),
                        None => return Ok(Placed::Corrupt),
                    }
                }
            }
            Some(_) => {
                #[cfg(feature = "trace-hydration")]
                hydration::here("eager: refined value kind");
                return Ok(Placed::Eager(row));
            }
        }
        // The standing reads the payload's versions: taken here, once, as
        // the checked row keeps only the key.
        let standing = row.standing();
        match row.checked_or_passed_over() {
            Ok(row) => Ok(Placed::InPlace(row, standing, viewed)),
            Err(DialogCorpusError::CorruptEntry(_)) => Ok(Placed::Corrupt),
            Err(error) => Err(error),
        }
    }

    /// [`Self::merge`] for a row bound in place: its slots and its claim
    /// share the scanned row, and nothing is materialized until something
    /// reads it. [`Self::place`] decided the row is bound in place.
    /// `layer` is where the row was read from, `None` for the primary.
    pub(crate) fn merge_scanned(
        &self,
        placement: &Placement,
        candidate: &mut Match,
        row: CheckedRow,
        version: Option<(Edition, [u8; 32])>,
        viewed: Option<Value>,
        layer: Option<&Entity>,
    ) -> Result<(), EvaluationError> {
        let standing = Standing::new(version).within(layer);
        let row = Scanned::new(row, viewed);
        // `in` is bound as `merge` binds it: only by a scan naming it.
        let binds = self
            .held_layer()
            .and_then(|term| term.shared_name().map(|name| (term, name)));
        candidate.reserve(4 + usize::from(binds.is_some()));
        if let Some((term, name)) = binds {
            let layer = layer.cloned().unwrap_or_else(memory_layer);
            candidate.bind_variable(name, term.binding_kind(), Value::Entity(layer))?;
        }
        if let Some(name) = self.the.shared_name() {
            candidate.bind_scanned(
                name,
                placement.the.as_ref(),
                &row,
                Part::The,
                placement.the_admitted,
            )?;
        }
        if let Some(name) = self.of.shared_name() {
            candidate.bind_scanned(
                name,
                placement.of.as_ref(),
                &row,
                Part::Of,
                placement.of_admitted,
            )?;
        }
        if let Some(name) = self.is.shared_name() {
            // `place` checked the value against the scan's kind.
            candidate.bind_scanned(name, placement.is.as_ref(), &row, Part::Is, true)?;
        }
        if let Some(name) = self.cause.shared_name() {
            candidate.bind_variable(name, self.cause.binding_kind(), Value::Bytes(CAUSE.into()))?;
        }
        self.bind_written(candidate)?;
        candidate.cite_scanned(&self.source, &row);
        match self.is.shared_name() {
            Some(name) => candidate.cite_variable_standing(name, standing),
            None => candidate.cite_standing(&self.source, standing),
        }
        Ok(())
    }

    pub(crate) fn admit(&self, fact: Fact) -> Option<Fact> {
        self.admit_placed(&self.placement(), fact)
    }

    /// [`Self::admit`] by `placement`, the scan's kinds and pin read once
    /// for the scan rather than for each row.
    pub(crate) fn admit_placed(&self, placement: &Placement, mut fact: Fact) -> Option<Fact> {
        if let Some(kind) = &placement.is {
            if self.stored {
                return kind.reads(&fact.is).then_some(fact);
            }
            fact.is = kind.view(fact.is)?;
            // A value pinned under a sized float is checked here: the
            // range the scan read holds every number that reads as it,
            // and no comparison stands behind it to check each row.
            if let Some(pinned) = &placement.pinned
                && !fact.is.same_number(pinned)
            {
                return None;
            }
        }
        self.admits(&fact).then_some(fact)
    }

    pub(crate) fn admits(&self, fact: &Fact) -> bool {
        if let Some(kind) = read_kind(&self.is)
            && !kind.admits(&fact.is)
        {
            return false;
        }
        // Only the refined check needs the attribute lifted into a
        // value; an unrefined kind admits every attribute the
        // selector already ranged over.
        if let Some(kind) = self.the.kind()
            && kind.refinement().is_some()
            && !kind.admits(&Value::Symbol(fact.the.clone()))
        {
            return false;
        }
        true
    }

    /// Resolves variables from the given match. `Absent` bindings
    /// leave the term unchanged (same as unbound); only Present
    /// bindings substitute.
    pub fn resolve(&self, source: &Match) -> Self {
        let the = self.the.resolve(source);
        let of = self.of.resolve(source);
        let is = resolved_is(&self.is, source);
        let cause = self.cause.resolve(source);
        // A scan with neither a layer nor a variable `deduced:` resolves
        // to itself there, and copies nothing for them.
        let (extent, deduced) = match self.extent.as_deref() {
            Some(extent) => {
                boxed_layer::extent(extent.layer.resolve(source), extent.deduced.resolve(source))
            }
            None => (None, self.deduced),
        };
        // A constant `deduced:` is held in the tag alone.
        let deduced = match deduced {
            boxed_layer::Deduced::Blank => self.deduced,
            resolved => resolved,
        };

        Self {
            the,
            of,
            is,
            cause,
            extent,
            deduced,
            source: self.source.clone(),
            ranged: self.ranged,
            stored: self.stored,
            followed: self.followed,
        }
    }

    /// Returns the schema describing this application's parameters.
    pub fn schema(&self) -> Schema {
        let requirement = Requirement::new_group();
        // A ranged attribute slot (a variable refined by a domain
        // prefix) constrains the scan by itself: the AEV range over
        // the prefix is the lookup, and every slot is derived from
        // what it yields. Otherwise one of the slots has to be
        // supplied for the scan to be more than a full sweep.
        let slot = if self.the.is_ranged() {
            Requirement::Optional
        } else {
            requirement.required()
        };
        let mut schema = Schema::new();

        // The slot carries the term's own kind, so a domain-refined
        // attribute variable keeps its refinement through inference
        // and the planner's re-stamping — the same way `is` does.
        schema.insert(
            "the".to_string(),
            Field {
                description: "The relation identifier".to_string(),
                content_type: Some(self.the.kind().unwrap_or_else(|| Kind::from(Type::Symbol))),
                requirement: slot.clone(),
                cardinality: Cardinality::One,
            },
        );

        schema.insert(
            "of".to_string(),
            Field {
                description: "Entity of the relation".to_string(),
                content_type: Some(Kind::from(Type::Entity)),
                requirement: slot.clone(),
                cardinality: Cardinality::One,
            },
        );

        // `None` means "no static info"; the unifier resolves at
        // rule-compile time.
        schema.insert(
            "is".to_string(),
            Field {
                description: "Value of the relation".to_string(),
                content_type: self.is.kind(),
                requirement: slot.clone(),
                cardinality: Cardinality::One,
            },
        );

        // Every fact has the one cause ([`CAUSE`]), so a bound one is
        // nothing to look up by: the scan needs another slot supplied.
        schema.insert(
            "cause".to_string(),
            Field {
                description: "Causal stamp of the relation".to_string(),
                content_type: Some(Kind::from(Type::Bytes)),
                requirement: Requirement::Optional,
                cardinality: Cardinality::One,
            },
        );

        // Bound, the layer narrows the read to one layer; unbound, the
        // scan binds it. It is not enough to look up by: the layer can be
        // the primary, and the scan then reads every fact there is.
        schema.insert(
            "in".to_string(),
            Field {
                description: "The layer the relation is read from".to_string(),
                content_type: Some(Kind::from(Type::Entity)),
                requirement: Requirement::Optional,
                cardinality: Cardinality::One,
            },
        );

        // A slot only for a read that names a term there: a constant
        // binds nothing, so every other scan's schema, the stored
        // claims' scans a concept reads by (`deduced: false`) among
        // them, is what it was before the term existed.
        if self.deduced == boxed_layer::Deduced::Named {
            schema.insert(
                "deduced".to_string(),
                Field {
                    description: "Whether the fact was deduced".to_string(),
                    content_type: Some(Kind::from(Type::Boolean)),
                    requirement: Requirement::Optional,
                    cardinality: Cardinality::One,
                },
            );
        }

        schema
    }

    /// Whether nothing can constrain this scan, whatever runs before it:
    /// it holds no constant and no range to look up by, and names no
    /// variable that another premise could bind to one. A layer is not
    /// one of them: scanning by it alone reads every fact it holds.
    pub(crate) fn is_unconstrained(&self) -> bool {
        self.the.is_blank()
            && self.of.is_blank()
            && self.is.is_blank()
            && matches!(
                Selector::<Constrained>::try_from(&self.clone().with_layer(Term::blank())),
                Err(EvaluationError::EmptySelector { .. })
            )
    }

    /// Estimate cost for Cardinality::Many semantics.
    pub fn estimate(&self, env: &Environment) -> Option<usize> {
        // A ranged attribute costs as a bound one: the prefix range
        // is an AEV lookup, wider than one attribute's but the same
        // access path.
        let the = self.the.is_bound(env) || self.the.is_ranged();
        let of = self.of.is_bound(env);
        let is = self.is.is_bound(env);

        estimate_cost(Cardinality::Many, the, of, is)
    }

    /// Returns the parameters for this query.
    pub fn parameters(&self) -> Parameters {
        let mut params = Parameters::new();

        params.insert("the".to_string(), Term::<Any>::from(&self.the));
        params.insert("of".to_string(), Term::<Any>::from(&self.of));
        params.insert("is".to_string(), self.is.clone());
        params.insert("cause".to_string(), Term::<Any>::from(&self.cause));
        params.insert("in".to_string(), Term::<Any>::from(self.layer()));
        // As in the schema: a constant `deduced:` is a filter, not a
        // parameter, and adds no entry.
        if let Some(deduced) = self.named_deduced() {
            params.insert("deduced".to_string(), Term::<Any>::from(deduced));
        }
        params
    }

    /// Evaluate yielding all matching facts.
    ///
    /// Standard EAV semantics: zero rows are yielded for an input
    /// when no fact matches the lookup: the premise filters the
    /// row. Set-widening (`Absent` on miss) lives at the semantic
    /// layer in [`OptionalAttributeQuery`](crate::optional::OptionalAttributeQuery).
    pub fn evaluate<'a, Env, M: Selection + 'a>(
        self,
        env: &'a Env,
        selection: M,
    ) -> Pin<Box<dyn Selection + 'a>>
    where
        Env: crate::Scope<'a>,
    {
        let selector = self;
        // Pipeline the probes: while this loop awaits one row's scan, the
        // scans the next rows will issue are offered as preload hints, so
        // a cold replica replicates them concurrently instead of paying
        // one round trip per row (see `super::pipelined`).
        let hinted = selector.clone();
        let selection = Box::pin(pipelined(selection, env, move |base| {
            if hinted.absent_blocked(base) {
                return None;
            }
            hinted.selecting(&hinted.resolve(base), base).ok()
        }));
        // The stream is boxed where it is built, and so is its input:
        // the generator holds its input and the pinned copy it iterates,
        // so an unboxed input sat in its state twice, and returning the
        // generator unboxed copied the whole state again at every layer
        // that wrapped or boxed it (several KiB per scan step, per row).
        // Decided on the first row, not per invocation: a scan probed once
        // per row of the step before it often yields nothing at all.
        let mut placement: Option<Placement> = None;
        Box::pin(try_stream! {
            for await candidate in selection {
                let mut base = candidate?;
                // Every row this one extends into shares its bindings.
                base.share();

                // An Absent-bound parameter matches nothing at the
                // scalar layer: filter the row without scanning.
                if selector.absent_blocked(&base) || selector.refuses_written(&base) {
                    continue;
                }

                let selection = selector.resolve(&base);
                if selection.matches_none() {
                    continue;
                }
                let input = selector.selecting(&selection, &base)?;
                let reading = selector.reading(&selection, &base);

                // A scan still binding each row's layer, `in` a variable
                // the row leaves unbound, reads each row with where it
                // came from, in a stream of its own (see
                // `extend_layered`), and so does one answering a fact
                // once for each layer that holds it. Any other scan reads its rows bare,
                // and pays nothing for the layer: with `in` a constant
                // the selector reads that layer alone, so every row is
                // its.
                if selection.binds_layer() || selection.by_place() {
                    let layered = Box::pin(reading.extend_layered(env, &base, input));
                    for await extension in layered {
                        yield extension?;
                    }
                } else {
                    let pinned = selection.pinned_layer();
                    let stream = Provider::<Select<'_>>::execute(env, input).await?;
                    for await fact in stream {
                        if let Some(extension) = reading.extend(&mut placement, &base, fact?, pinned)? {
                            yield extension;
                        }
                    }
                }
            }
        })
    }

    /// Whether `base` asks this scan for a number written out that its type
    /// reads no number as: a `-3` of a `natural`, any number of a text. Such
    /// a claim holds no such row, whatever is stored under it.
    #[inline(always)]
    pub(crate) fn refuses_written(&self, base: &Match) -> bool {
        base.writes()
            && self
                .is
                .name()
                .filter(|name| base.written(name))
                .and_then(|name| Some((base.value_of(name)?, self.is.kind()?)))
                .is_some_and(|(value, kind)| !kind.reads(value))
    }

    /// The scan that reads and meets the rows of `resolved`, this scan over
    /// `base`: this one, whose value variable each row is bound to, met by
    /// the number the row reads as; or `resolved`, whose value the row does
    /// not bind, where that is a number written out, met by what is stored
    /// ([`Asked::Written`]), or a value pinned under a sized float, which its
    /// own [`admit`](Self::admit) checks.
    #[inline]
    pub(crate) fn reading<'a>(&'a self, resolved: &'a Self, base: &Match) -> &'a Self {
        let written = base.writes() && self.is.name().is_some_and(|name| base.written(name));
        if written || resolved.pins_value() {
            resolved
        } else {
            self
        }
    }

    /// Whether `resolved`, this scan over `base`, looks for its value in a
    /// range of numbers: a value another read bound, which this scan's type
    /// reads several numbers as.
    pub(crate) fn reads_range(&self, resolved: &Self, base: &Match) -> bool {
        let reading = self.is.kind();
        reading.as_ref().is_some_and(reads_several)
            && asked(&self.is, &resolved.is, reading.as_ref(), base).is_some_and(
                |asked| matches!(asked, Asked::Bound(value, _) if value.data_type().is_number()),
            )
    }

    /// `base` extended by each row of `input`, read with its layer: the
    /// read of a scan binding each row's layer, `in` a variable.
    ///
    /// A stream of its own, boxed by the caller, so that the layers and
    /// the row with its index are this stream's state and not the
    /// plain read's: `evaluate`'s generator is built per scan and holds
    /// its locals for every row of its input, and a generator holds
    /// every branch's locals at once, so the layered read's sat in the
    /// plain read's state, which pays for them though it never takes
    /// this branch. Held through a box, they cost it a pointer.
    fn extend_layered<'a, 'b, Env>(
        &'b self,
        env: &'a Env,
        base: &'b Match,
        input: Selector<Constrained>,
    ) -> impl Selection + 'b
    where
        Env: crate::Scope<'a>,
        'a: 'b,
    {
        try_stream! {
            let Layered { layers, rows } = Provider::<SelectIn<'_>>::execute(env, input).await?;
            let mut placement: Option<Placement> = None;
            for await row in rows {
                let (fact, at) = row?;
                let layer = &layers[usize::from(at)];
                if let Some(extension) = self.extend(&mut placement, base, fact, Some(layer))? {
                    yield extension;
                }
            }
        }
    }

    /// `base` extended by the row `fact`, read from `layer` (`None` is
    /// the primary); `None` for a row the scan does not admit.
    ///
    /// A row the scan's kinds admit as stored is bound in place
    /// ([`Self::place`]), and materializes only when something reads it;
    /// any other admitted row materializes exactly once here: the merge
    /// and tombstone layers upstream never did. A row whose stored bytes
    /// fail validation (`CorruptEntry`) is a corrupt or foreign-written
    /// tree entry: ignored rather than failing the query. `placement` is
    /// decided on the scan's first row, unless the scan's value is pinned.
    /// Inlined, as it was before it was
    /// written once for both kinds of row: called per row, with the row
    /// moved in.
    #[inline(always)]
    fn extend(
        &self,
        placement: &mut Option<Placement>,
        base: &Match,
        fact: FactView,
        layer: Option<&Entity>,
    ) -> Result<Option<Match>, EvaluationError> {
        // A scan whose value is pinned under a sized float carries the
        // row's own value in its kind ([`resolved_value`]), so what it places
        // is decided for this row alone: decided once, every later row
        // would be checked against the first row's value.
        // Whether it is pinned is the row's own, not the scan's: probed
        // once per row of the step before it, the scan pins a value a
        // sized float reads apart from what is stored and not another, so
        // only the unpinned placement is decided once and kept.
        if self.pins_value() {
            return self.extend_pinned(base, fact, layer);
        }
        let placement = placement.get_or_insert_with(|| self.placement());
        self.extend_placed(placement, base, fact, layer)
    }

    /// [`Self::extend`] of a row whose value is pinned, by the placement
    /// decided for it alone. Out of line, so that a scan of unpinned rows
    /// holds no second placement.
    #[inline(never)]
    fn extend_pinned(
        &self,
        base: &Match,
        fact: FactView,
        layer: Option<&Entity>,
    ) -> Result<Option<Match>, EvaluationError> {
        self.extend_placed(&self.placement(), base, fact, layer)
    }

    /// Whether `row` is met by the number this scan's value is written as:
    /// a tree that keys each number type in its own band scans without the
    /// bound. A row whose value does not decode is left to the read of it.
    #[inline]
    fn takes_written(&self, row: &FactView) -> bool {
        match &self.is {
            Term::Constant(written) if written.data_type().is_number() => row
                .value()
                .map_or(true, |stored| Asked::Written(written).met_by(&stored)),
            _ => true,
        }
    }

    /// [`Self::extend`] by `placement`.
    #[inline(always)]
    fn extend_placed(
        &self,
        placement: &Placement,
        base: &Match,
        fact: FactView,
        layer: Option<&Entity>,
    ) -> Result<Option<Match>, EvaluationError> {
        if !self.takes_written(&fact) {
            return Ok(None);
        }
        // The layer the row lies in: the one the read named or bound, or
        // the one a row of another layer than the primary says it came
        // from. The standing carries it, so what is deduced from the row
        // can lie there too; a row of the primary carries none.
        let stamp = match layer {
            Some(layer) => Some(layer.clone()),
            None => fact.layer().cloned(),
        };
        let layer = stamp.as_ref();
        let fact = match self.place(placement, base, fact)? {
            Placed::InPlace(row, standing, viewed) => {
                let mut extension = base.clone();
                let merged =
                    self.merge_scanned(placement, &mut extension, row, standing, viewed, layer);
                return Ok(agreed(merged)?.then_some(extension));
            }
            Placed::Corrupt => return Ok(None),
            Placed::Eager(fact) => fact,
        };
        let standing = fact.standing();
        #[cfg(feature = "trace-hydration")]
        hydration::here("fact (eager)");
        let fact = match fact.to_owned() {
            Ok(fact) => fact,
            Err(DialogCorpusError::CorruptEntry(reason)) => {
                dialog_corpus::pass_over(fact.key(), reason);
                return Ok(None);
            }
            Err(error) => return Err(error.into()),
        };
        // Typed `is`/`the` slots filter facts falling outside their
        // kinds.
        let Some(fact) = self.admit_placed(placement, fact) else {
            return Ok(None);
        };
        let mut extension = base.clone();
        let merged = self.merge(&mut extension, fact, standing, layer);
        Ok(agreed(merged)?.then_some(extension))
    }

    /// Execute this query, returning a stream of claims.
    pub fn perform<'a, Env>(self, env: &'a Env) -> impl Output<Claim> + 'a
    where
        Env: crate::Scope<'a>,
        Self: Sized,
    {
        Application::perform(self, env)
    }
}

impl Application for AttributeQueryAll {
    type Conclusion = Claim;

    fn evaluate<'a, Env, M: Selection + 'a>(self, selection: M, env: &'a Env) -> impl Selection + 'a
    where
        Env: crate::Scope<'a>,
    {
        self.evaluate(env, selection)
    }

    fn realize(&self, input: Match) -> Result<Claim, EvaluationError> {
        input.prove(&self.source)
    }

    fn bindings(&self, claim: &Claim) -> Option<Match> {
        AttributeQueryAll::bindings(self, claim)
    }
}

impl TryFrom<&AttributeQueryAll> for Selector<Constrained> {
    type Error = EvaluationError;

    fn try_from(from: &AttributeQueryAll) -> Result<Self, Self::Error> {
        from.selector(None)
    }
}

impl AttributeQueryAll {
    /// The selector of `resolved`, this scan with the values `source` binds:
    /// a number another read bound is looked for wherever this scan's type
    /// reads it ([`Asked::reach`]), and one written out at that number.
    pub(crate) fn selecting(
        &self,
        resolved: &Self,
        source: &Match,
    ) -> Result<Selector<Constrained>, EvaluationError> {
        match self.is.name() {
            Some(name) if resolved.is.is_constant() && !source.written(name) => {
                resolved.selector(self.is.kind().as_ref())
            }
            _ => resolved.selector(None),
        }
    }

    /// The selector of this scan, its value, where it is a number another
    /// read bound, read through `reading`.
    fn selector(&self, reading: Option<&Kind>) -> Result<Selector<Constrained>, EvaluationError> {
        let from = self;
        let mut selector: Option<Selector<Constrained>> = None;

        match &from.the {
            Term::Constant(the) => {
                let relation = CorpusRelation::try_from(the.clone()).map_err(|_| {
                    EvaluationError::Store("Could not convert value to Attribute".to_string())
                })?;
                selector = Some(match selector {
                    None => Selector::new().the(relation),
                    Some(s) => s.the(relation),
                });
            }
            Term::Variable { .. } => {
                // A prefix refinement the planner stamped onto the
                // attribute variable becomes an AEV range bound.
                // Conformance-only refinements carry no prefix and
                // produce no range bound.
                if let Some(prefix) = from
                    .the
                    .kind()
                    .as_ref()
                    .and_then(Kind::refinement)
                    .and_then(|refinement| refinement.prefix.clone())
                {
                    selector = Some(match selector {
                        None => Selector::new().the_starting_with(prefix),
                        Some(s) => s.the_starting_with(prefix),
                    });
                }
                // A name-shape refinement narrows the scan to the
                // shape's contiguous half of the domain range (when
                // the prefix above is a whole domain) or filters
                // per entry otherwise. A shape alone is not a range,
                // so it never constitutes the selector's sole
                // constraint.
                if let Some(shape) = from
                    .the
                    .kind()
                    .as_ref()
                    .and_then(Kind::refinement)
                    .and_then(|refinement| refinement.name_shape)
                {
                    selector = selector.map(|s| s.with_name_shape(shape));
                }
                // An interval refinement on the attribute variable becomes
                // a range of the attribute: under a bound entity, a part
                // of that entity's facts in the EAV index, which is how a
                // window of a keyed collection is read (the attribute of
                // an entry is its domain, a `/`, and its key, so the
                // attributes of one domain order as the keys do). The
                // interval comes from a comparison that still filters each
                // row: one over this variable, or one over the key of a
                // collection, whose range `Conjunction::bounded` restates
                // over the attribute. Pushed only when the kind admits
                // attributes alone, as an interval over a value is.
                if let Some(kind) = from.the.kind().as_ref()
                    && kind.primitive_part().required() == Primitive::from(Type::Symbol)
                    && let Some(interval) = kind
                        .refinement()
                        .and_then(|refinement| refinement.interval.as_ref())
                    && interval.value_type == Type::Symbol
                {
                    for (bound, lower) in [(&interval.lower, true), (&interval.upper, false)] {
                        let Some(bound) = bound else { continue };
                        let Some((Value::Symbol(attribute), [])) =
                            decode_value(Type::Symbol, &bound.encoded)
                        else {
                            continue;
                        };
                        selector = Some(push_attribute_bound(
                            selector.take(),
                            attribute.to_string(),
                            bound.inclusive,
                            lower,
                        ));
                    }
                }
            }
        }

        match &from.of {
            Term::Constant(of) => {
                let entity = Entity::try_from(of.clone()).map_err(|_| {
                    EvaluationError::Store("Could not convert value to Entity".to_string())
                })?;
                selector = Some(match selector {
                    None => Selector::new().of(entity.clone()),
                    Some(s) => s.of(entity),
                });
            }
            Term::Variable { .. } => {
                // A prefix refinement on the entity variable becomes
                // an EAV range bound over the URI's raw head.
                // Conformance-only refinements carry no prefix and
                // produce no range bound.
                if let Some(prefix) = from
                    .of
                    .kind()
                    .as_ref()
                    .and_then(Kind::refinement)
                    .and_then(|refinement| refinement.prefix.clone())
                {
                    selector = Some(match selector {
                        None => Selector::new().of_starting_with(prefix),
                        Some(s) => s.of_starting_with(prefix),
                    });
                }
            }
        }

        match &from.is {
            // A number is the range of that one number, compared as it is
            // whatever type holds it (#1145); a tree keying each type in
            // its own band scans without it, and the merge keeps the rows
            // of that number.
            // A number another read bound is looked for wherever the scan's
            // type reads it ([`Asked::reach`]). Each only narrows the scan:
            // a row is met with the number as it is read.
            Term::Constant(value) if value.data_type().is_number() => {
                match Asked::Bound(value, reading).reach() {
                    Reach::Range { lower, upper } => {
                        for (end, lower) in [(lower, true), (upper, false)] {
                            if let Some((number, inclusive)) = end {
                                selector =
                                    Some(push_bound(selector.take(), number, inclusive, lower));
                            }
                        }
                        selector = selector.map(Selector::across_numbers);
                    }
                    Reach::Point if by_places(value) => {
                        selector = Some(match selector {
                            None => Selector::new().is(value.clone()),
                            Some(s) => s.is(value.clone()),
                        });
                    }
                    Reach::Point => {
                        let bounded = push_bound(selector.take(), value.clone(), true, true);
                        selector = Some(
                            push_bound(Some(bounded), value.clone(), true, false).across_numbers(),
                        );
                    }
                }
            }
            Term::Constant(value) => {
                selector = Some(match selector {
                    None => Selector::new().is(value.clone()),
                    Some(s) => s.is(value.clone()),
                });
            }
            Term::Variable { .. } => {
                // A prefix refinement the planner stamped onto the value
                // variable (e.g. from a `text/starts-with` constraint on it)
                // becomes a VAE range bound over the value. The M3
                // value-in-key format sorts values order-preservingly — and
                // spilled strings sort into the same band by their in-key
                // prefix, so the pushed range covers them too (the scan
                // loads and post-filters the rare probe that outruns the
                // stored prefix). Pushed ONLY when the kind admits nothing
                // but strings: the pushed range brackets the String band,
                // and the scan is the row generator, so a kind that still
                // admits Symbol or Entity lexical forms (which the residual
                // refinement would match) must keep the un-narrowed scan or
                // those rows would be silently dropped.
                // Conformance-only refinements carry no prefix and add no bound.
                if let Some(kind) = from.is.kind().as_ref()
                    && kind.primitive_part().required() == Primitive::from(Type::String)
                    && let Some(prefix) = kind
                        .refinement()
                        .and_then(|refinement| refinement.prefix.clone())
                {
                    selector = Some(match selector {
                        None => Selector::new().is_starting_with(prefix),
                        Some(s) => s.is_starting_with(prefix),
                    });
                }
                // An interval refinement (from a comparison predicate on the
                // value variable) becomes VAE range bounds. Pushed ONLY when
                // the kind admits exactly one comparable type: a numeric
                // comparison adapts its literal to each ROW's type, so a
                // NUMERIC-wide kind admits rows of other numeric types that a
                // single-band range would silently drop (and a STRING_LIKE-
                // wide kind admits symbol rows a String band would drop). The
                // bound literal adapts to the scanned type exactly as the row
                // filter would — numeric literals losslessly, non-numeric
                // literals only to their own type; a bound that cannot adapt
                // pushes nothing (the residual comparison filters every row
                // of that type anyway).
                //
                // A kind reading its numbers through a float, sized or not,
                // reads many stored numbers as one (`float` reads 2^53 + 1
                // as 2^53), so a bound on what it reads
                // is pushed as the range of stored numbers that read on
                // its side of the bound ([`widened`]), and the row filter
                // (the comparison, or the pin `admit` checks) decides.
                if let Some(kind) = from.is.kind().as_ref()
                    && let Some(interval) = kind
                        .refinement()
                        .and_then(|refinement| refinement.interval.as_ref())
                    && let Some((data_type, across)) =
                        pushable_type(kind.primitive_part().required(), interval.value_type)
                {
                    let view = kind.literal_reading();
                    for (bound, lower) in [(&interval.lower, true), (&interval.upper, false)] {
                        let Some(bound) = bound else { continue };
                        let Some(value) =
                            adapt_bound(interval.value_type, &bound.encoded, data_type)
                        else {
                            continue;
                        };
                        let pushed = match view {
                            None => Some((value, bound.inclusive)),
                            // A number that reads below a float is itself
                            // below it, and one that reads above it above.
                            Some(Type::Float) if !bound.inclusive => Some((value, false)),
                            Some(view) => widened(view, &value, lower),
                        };
                        if let Some((value, inclusive)) = pushed {
                            selector = Some(push_bound(selector.take(), value, inclusive, lower));
                        }
                    }
                    if across || view.is_some() {
                        selector = selector.map(Selector::across_numbers);
                    } else if from.ranged {
                        selector = selector.map(Selector::narrowing_numbers);
                    }
                }
            }
        }

        // A constant layer constrains the scan too: with every other term
        // a variable, the scan reads the whole layer.
        match (from.layer(), selector) {
            (Term::Constant(layer), selector) => {
                let layer = Entity::try_from(layer.clone()).map_err(|_| {
                    EvaluationError::Store("Could not convert value to Entity".to_string())
                })?;
                Ok(match selector {
                    Some(selector) => selector.in_layer(layer),
                    None => Selector::new().only_in(layer),
                })
            }
            (Term::Variable { .. }, Some(selector)) => Ok(selector),
            (Term::Variable { .. }, None) => Err(EvaluationError::EmptySelector {
                message: "At least one field, or the layer, must be constrained".to_string(),
            }),
        }
    }
}

/// Whether the selector of a scan bounds its value: `is` is a free variable
/// whose kind carries an interval that the selector can state. Such a scan
/// comes in value order, whatever else is true of it.
pub(crate) fn selects_value_range(is: &Term<Any>) -> bool {
    if !matches!(is, Term::Variable { .. }) {
        return false;
    }
    let Some(kind) = is.kind() else {
        return false;
    };
    let Some(interval) = kind
        .refinement()
        .and_then(|refinement| refinement.interval.as_ref())
    else {
        return false;
    };
    let Some((data_type, _)) = pushable_type(kind.primitive_part().required(), interval.value_type)
    else {
        return false;
    };
    [&interval.lower, &interval.upper]
        .into_iter()
        .flatten()
        .any(|bound| adapt_bound(interval.value_type, &bound.encoded, data_type).is_some())
}

/// The term a scan's `is` resolves to over `source`: itself where `source`
/// binds it no value.
#[inline(always)]
pub(crate) fn resolved_is(is: &Term<Any>, source: &Match) -> Term<Any> {
    match source.lookup(is).and_then(|binding| binding.content()) {
        Ok(value) => resolved_value(is, value),
        Err(_) => is.clone(),
    }
}

/// The term a value bound to a scan's `is` resolves to: the value, looked
/// for wherever the scan's type reads it ([`AttributeQueryAll::selecting`])
/// and met by each row as it is read ([`Asked`]). Where `is` reads through a
/// sized float it is the value pinned ([`Kind::pin`]): the sized float reads
/// the value asked for too, a written `0.1` among them, as its nearest, and
/// the scan's own [`admit`](AttributeQueryAll::admit) keeps the rows that
/// read as it. That exception goes with the sized float types (#1211,
/// R78.6).
fn resolved_value(is: &Term<Any>, value: Value) -> Term<Any> {
    if let Term::Variable {
        descriptor: Any(Some(kind)),
        ..
    } = is
        && kind.float_view().is_some()
        && value.data_type().is_number()
        && let Some(read) = kind.view(value.clone())
        && let Some(pin) = kind.pin(&read)
    {
        return Term::<Any>::blank().with_kind(pin);
    }
    Term::Constant(value)
}

/// The value a scan whose value term is `is`, and resolves to `resolved`
/// over `source`, meets its rows with, read through `reading`, the type of
/// `is`: `None` where it asks for none, or for a value pinned under a sized
/// float.
pub(crate) fn asked<'a>(
    is: &Term<Any>,
    resolved: &'a Term<Any>,
    reading: Option<&'a Kind>,
    source: &Match,
) -> Option<Asked<'a>> {
    let value = resolved.as_constant()?;
    Some(match is.name() {
        Some(name) if !source.written(name) => Asked::Bound(value, reading),
        _ => Asked::Written(value),
    })
}

/// The type a scan reads its rows through, from its value term: a
/// variable's type, or a constant's own type where it is no number. A
/// number constant finds the rows that are its number, whatever type holds
/// them (#1145), so it reads the numbers of any type, each as it is: its own
/// type would read a stored `4.3` as the integer `4`. A value of another type
/// is no claim it reads, and takes no part in the election (#1308).
pub(crate) fn read_kind(is: &Term<Any>) -> Option<Kind> {
    match is {
        Term::Constant(value) if value.data_type().is_number() => {
            Some(Kind::Primitive(Primitive::NUMBERS))
        }
        term => term.kind(),
    }
}

/// Whether `is` is a value pinned under a sized float ([`resolved_value`]).
fn pins(is: &Term<Any>) -> bool {
    matches!(is, Term::Variable {
        name: None,
        descriptor: Any(Some(kind @ Kind::Refined(..))),
    } if kind.pinned().is_some())
}

/// The bound on stored numbers a bound on what `view`, a float, sized or
/// not, reads stands for: `bound` read as `view`'s nearest value `c`, then the
/// midpoint between `c` and its neighbour on the far side of the bound,
/// admitted where it rounds to `c` (ties go to the even one). Every stored
/// number reading on `c`'s side of the bound lies within it, and a number
/// past it reads as the neighbour. A float of 64 bits has no midpoint among the
/// stored numbers, so its neighbour bounds it, admitted. `None` where the
/// bound is no finite number of `view`: nothing is pushed, and the row
/// filter decides alone.
fn widened(view: ValueDataType, bound: &Value, lower: bool) -> Option<(Value, bool)> {
    // A whole bound is read as a float first, as the view reads a whole
    // number.
    let Value::Float(number) = bound.clone().viewed_as(ValueDataType::Float)? else {
        return None;
    };
    match view {
        ValueDataType::F32 => {
            let near = number as f32;
            if !near.is_finite() {
                return None;
            }
            let neighbour = if lower {
                near.next_down()
            } else {
                near.next_up()
            };
            // Past `float:32`'s greatest value nothing is read: a number
            // there reads as no `float:32`.
            if !neighbour.is_finite() {
                return Some((Value::Float(f64::from(near)), true));
            }
            let edge = (f64::from(near) + f64::from(neighbour)) / 2.0;
            Some((Value::Float(edge), edge as f32 == near))
        }
        _ => {
            if !number.is_finite() {
                return None;
            }
            let neighbour = if lower {
                number.next_down()
            } else {
                number.next_up()
            };
            neighbour
                .is_finite()
                .then_some((Value::Float(neighbour), true))
        }
    }
}

/// Whether a range of the stored number holds each row that a comparison over
/// `is` keeps. The range applies to the stored number, and the comparison sees
/// the number as the kind reads it, so the two must agree. They agree for a kind
/// of one type other than a float, whose bound has a lens that reads each row the
/// same way, and for a kind of every number type, which reads each as it is. They
/// do not agree where a kind can round or narrow a number: `float:32` reads 0.1
/// above 0.1000000001, `float:` reads the natural 2^53 + 1 as 2^53, and
/// `natural:16` reads 5.5 as 5, though its bound crosses number types with no lens.
pub(crate) fn pushes_interval(is: &Term<Any>) -> bool {
    if !selects_value_range(is) {
        return false;
    }
    let Some(kind) = is.kind() else {
        return false;
    };
    let viewed = kind
        .refinement()
        .is_some_and(|refinement| !refinement.views.is_empty());
    let primitive = kind.primitive_part().required();
    !viewed
        && primitive != Primitive::from(Type::Float)
        && (primitive == Primitive::NUMERIC
            || primitive == Primitive::NUMBERS
            || single_comparable_type(primitive).is_some())
}

/// The type an interval bound is pushed as, if it can be, and whether it
/// spans number types. A kind of one comparable type pushes as that type.
/// A kind of several number types pushes its literal as written, marked to
/// admit every number type: a tree keying numbers in one band scans that
/// range, and one keying each type in its own band scans without it (see
/// `Selector::across_numbers`).
fn pushable_type(primitive: Primitive, literal: Type) -> Option<(Type, bool)> {
    if let Some(single) = single_comparable_type(primitive) {
        return Some((single, false));
    }
    let numbers = !primitive.is_empty()
        && primitive.intersect(Primitive::NUMBERS) == Some(primitive)
        && Primitive::NUMBERS.contains(literal);
    numbers.then_some((literal, true))
}

/// The single comparable type a primitive set admits, or `None` when it
/// admits none, several, or any non-comparable member — the gate for
/// pushing an interval bound into a scan range (see the pushdown comment
/// above).
fn single_comparable_type(primitive: Primitive) -> Option<Type> {
    [
        Type::UnsignedInt,
        Type::SignedInt,
        Type::Float,
        Type::Decimal,
        Type::String,
        Type::Symbol,
        Type::Entity,
        Type::Bytes,
    ]
    .into_iter()
    .find(|comparable| primitive == Primitive::from(*comparable))
}

/// Decodes an interval bound's literal and adapts it to the scanned
/// column's type, exactly as the comparison predicate adapts its literal
/// per row: a same-type bound passes through, a numeric literal adapts
/// LOSSLESSLY across the numeric types, and nothing else adapts. `None`
/// means no push: an unadaptable literal (`1.5` against integer data, a
/// string against a symbol column) admits no row of that type, and the
/// residual comparison already filters them all.
fn adapt_bound(literal_type: Type, encoded: &[u8], data_type: Type) -> Option<Value> {
    let (value, rest) = decode_value(literal_type, encoded)?;
    if !rest.is_empty() {
        return None;
    }
    if literal_type == data_type {
        return Some(value);
    }
    if data_type == Type::Decimal && literal_type.is_number() {
        return value.viewed_as(data_type);
    }
    Numeric::try_from(value)
        .ok()?
        .instantiate(data_type)
        .map(Value::from)
}

/// Extends `selector` with one interval bound, choosing the matching
/// range constructor.
fn push_bound(
    selector: Option<Selector<Constrained>>,
    value: Value,
    inclusive: bool,
    lower: bool,
) -> Selector<Constrained> {
    match selector {
        Some(constrained) => match (lower, inclusive) {
            (true, true) => constrained.is_at_least(value),
            (true, false) => constrained.is_greater_than(value),
            (false, true) => constrained.is_at_most(value),
            (false, false) => constrained.is_less_than(value),
        },
        None => match (lower, inclusive) {
            (true, true) => Selector::new().is_at_least(value),
            (true, false) => Selector::new().is_greater_than(value),
            (false, true) => Selector::new().is_at_most(value),
            (false, false) => Selector::new().is_less_than(value),
        },
    }
}

/// Extends `selector` with one bound of an attribute range, choosing the
/// matching range constructor.
fn push_attribute_bound(
    selector: Option<Selector<Constrained>>,
    attribute: String,
    inclusive: bool,
    lower: bool,
) -> Selector<Constrained> {
    match selector {
        Some(constrained) => match (lower, inclusive) {
            (true, true) => constrained.the_at_least(attribute),
            (true, false) => constrained.the_greater_than(attribute),
            (false, true) => constrained.the_at_most(attribute),
            (false, false) => constrained.the_less_than(attribute),
        },
        None => match (lower, inclusive) {
            (true, true) => Selector::new().the_at_least(attribute),
            (true, false) => Selector::new().the_greater_than(attribute),
            (false, true) => Selector::new().the_at_most(attribute),
            (false, false) => Selector::new().the_less_than(attribute),
        },
    }
}

impl Display for AttributeQueryAll {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        write!(f, "Claim {{")?;
        write!(f, "the: {},", self.the)?;
        write!(f, "of: {},", self.of)?;
        write!(f, "is: {},", self.is)?;
        write!(f, "cause: {},", self.cause)?;
        if !self.layer().is_blank() {
            write!(f, "in: {},", self.layer())?;
        }
        if self.deduced != boxed_layer::Deduced::Blank {
            write!(f, "deduced: {},", self.deduced())?;
        }
        write!(f, "}}")
    }
}

/// Whether a row merged: `false` where the row read binds a variable to
/// a value other than the one the row it extends holds for it (see
/// [`Match::bind`]), which is no match, not an error.
pub(crate) fn agreed(merged: Result<(), EvaluationError>) -> Result<bool, EvaluationError> {
    match merged {
        Ok(()) => Ok(true),
        Err(EvaluationError::Assignment { .. }) => Ok(false),
        Err(error) => Err(error),
    }
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::*;
    use crate::attribute::query::DynamicAttributeQuery;
    use crate::corpus::encode_value_owned;
    use crate::query::Output;
    use crate::session::RuleRegistry;
    use crate::source::test::TestEnv;
    use crate::the;
    use crate::type_system::{Conformance, Interval, IntervalBound, NameShape, Refinement, Views};
    use crate::types::Typed;
    use dialog_peer::helpers::{test_repo, test_session_with_peer};
    use std::slice::from_ref;

    /// Reading a number as stored changes how `is` is bound and no slot: a
    /// constant that names nothing is found in each slot either way, alone
    /// and beside the others.
    #[dialog_common::test]
    fn it_finds_a_constant_naming_nothing_whether_or_not_it_holds_numbers_as_stored() {
        const SLOTS: [&str; 5] = ["the", "of", "cause", "in", "deduced"];
        // A number is of no type that a slot takes.
        fn held<T: Typed>(wrong: &[&str], slot: &str) -> Term<T> {
            match wrong.contains(&slot) {
                true => Term::Constant(Value::from(5i64)),
                false => Term::var(slot),
            }
        }
        let cases = SLOTS.iter().map(from_ref).chain([&SLOTS[..]]);
        for wrong in cases {
            let read = AttributeQueryAll::new(
                held(wrong, "the"),
                held(wrong, "of"),
                Term::Constant(Value::from(5i64)),
                held(wrong, "cause"),
            )
            .with_layer(held(wrong, "in"))
            .with_deduced(held(wrong, "deduced"));
            for read in [read.clone(), read.holding_stored()] {
                let mut found = Vec::new();
                read.each_slot(&mut |slot| {
                    if slot.misread().is_some() {
                        found.push(slot.name);
                    }
                });
                assert_eq!(found, wrong, "stored: {}", read.stored);
            }
        }
    }

    /// A prefix refinement stamped onto a variable term becomes a
    /// range bound on the selector — the end of the
    /// predicate → inference → planner → scan pipeline.
    #[dialog_common::test]
    fn it_pushes_prefix_refinements_into_the_selector() -> anyhow::Result<()> {
        let entity_kind = Kind::from(Type::Entity)
            .with_prefix("did:key:")
            .expect("entity is textual");
        let query = AttributeQueryAll::new(
            Term::from(the!("person/name")),
            Term::<Entity>::var("e").with_kind(entity_kind),
            Term::var("v"),
            Term::var("cause"),
        );
        let selector = Selector::<Constrained>::try_from(&query)?;
        assert_eq!(selector.entity_prefix(), Some("did:key:"));

        let attribute_kind = Kind::from(Type::Symbol)
            .with_prefix("person/")
            .expect("symbol is textual");
        let query = AttributeQueryAll::new(
            Term::<Relation>::var("a").with_kind(attribute_kind),
            Term::<Entity>::var("e"),
            Term::var("v"),
            Term::var("cause"),
        );
        let selector = Selector::<Constrained>::try_from(&query)?;
        assert_eq!(selector.attribute_prefix(), Some("person/"));

        // A name-shape refinement rides the same lowering: the
        // selector carries the shape, and under a whole-domain
        // prefix the storage layer narrows the scan to the shape's
        // half of the domain range.
        let members_kind = Kind::from(Type::Symbol)
            .with_prefix("todo.list/")
            .expect("symbol is textual")
            .with_name_shape(NameShape::Position)
            .expect("shapes compose with prefixes");
        let query = AttributeQueryAll::new(
            Term::<Relation>::var("a").with_kind(members_kind),
            Term::<Entity>::var("e"),
            Term::var("v"),
            Term::var("cause"),
        );
        let selector = Selector::<Constrained>::try_from(&query)?;
        assert_eq!(selector.attribute_prefix(), Some("todo.list/"));
        assert_eq!(selector.name_shape(), Some(NameShape::Position));

        // A prefix refinement on the value variable (e.g. from a
        // `text/starts-with` constraint) becomes a VAE value-range bound.
        let value_kind = Kind::from(Type::String)
            .with_prefix("alice")
            .expect("string is textual");
        let query = AttributeQueryAll::new(
            Term::from(the!("person/name")),
            Term::<Entity>::var("e"),
            Term::var("v").with_kind(value_kind),
            Term::var("cause"),
        );
        let selector = Selector::<Constrained>::try_from(&query)?;
        assert_eq!(selector.value_prefix(), Some("alice"));

        // An unrefined variable contributes nothing, as before.
        let query = AttributeQueryAll::new(
            Term::from(the!("person/name")),
            Term::<Entity>::var("e"),
            Term::var("v"),
            Term::var("cause"),
        );
        let selector = Selector::<Constrained>::try_from(&query)?;
        assert_eq!(selector.entity_prefix(), None);
        assert_eq!(selector.attribute_prefix(), None);
        assert_eq!(selector.value_prefix(), None);
        Ok(())
    }

    /// An interval refinement on the attribute variable becomes a range of
    /// the attribute on the selector, beside the domain prefix and the name
    /// shape that the scan of a keyed collection carries. A kind that
    /// admits more than attributes pushes none: a range of attributes
    /// would drop the rows of its other members.
    #[dialog_common::test]
    fn it_pushes_an_attribute_interval_into_the_selector() -> anyhow::Result<()> {
        let lower: CorpusRelation = "todo.list/n010".parse()?;
        let upper: CorpusRelation = "todo.list/n020".parse()?;
        let kind = Kind::from(Type::Symbol)
            .with_prefix("todo.list/")
            .expect("symbol is textual")
            .with_name_shape(NameShape::Symbol)
            .expect("shapes compose with prefixes")
            .with_interval(&Value::Symbol(lower.clone()), true, true)
            .expect("an attribute admits an interval")
            .with_interval(&Value::Symbol(upper), false, false)
            .expect("an attribute admits an interval");
        let query = AttributeQueryAll::new(
            Term::<Relation>::var("a").with_kind(kind),
            Term::<Entity>::var("e"),
            Term::var("v"),
            Term::var("cause"),
        );
        let selector = Selector::<Constrained>::try_from(&query)?;
        assert_eq!(selector.attribute_prefix(), Some("todo.list/"));
        assert_eq!(selector.name_shape(), Some(NameShape::Symbol));
        let pushed = selector
            .attribute_lower()
            .expect("the lower bound is pushed");
        assert_eq!(pushed.attribute, "todo.list/n010");
        assert!(pushed.inclusive);
        let pushed = selector
            .attribute_upper()
            .expect("the upper bound is pushed");
        assert_eq!(pushed.attribute, "todo.list/n020");
        assert!(!pushed.inclusive);

        // One side alone pushes that side alone.
        let kind = Kind::from(Type::Symbol)
            .with_interval(&Value::Symbol(lower.clone()), false, true)
            .expect("an attribute admits an interval");
        let query = AttributeQueryAll::new(
            Term::<Relation>::var("a").with_kind(kind),
            Term::<Entity>::var("e"),
            Term::var("v"),
            Term::var("cause"),
        );
        let selector = Selector::<Constrained>::try_from(&query)?;
        assert!(!selector.attribute_lower().expect("pushed").inclusive);
        assert!(selector.attribute_upper().is_none());

        // An interval of text is no range of attributes.
        let kind = Kind::from(Primitive::TEXTUAL)
            .with_prefix("todo.list/")
            .expect("text has a prefix")
            .with_interval(&Value::String("todo.list/n010".into()), true, true)
            .expect("text admits an interval");
        let query = AttributeQueryAll::new(
            Term::<Relation>::var("a").with_kind(kind),
            Term::<Entity>::var("e"),
            Term::var("v"),
            Term::var("cause"),
        );
        let selector = Selector::<Constrained>::try_from(&query)?;
        assert!(selector.attribute_lower().is_none() && selector.attribute_upper().is_none());
        Ok(())
    }

    /// An interval refinement stamped onto a single-numeric-typed value
    /// variable becomes VAE range bounds on the selector; the bound
    /// literal adapts to the scanned type exactly as the residual
    /// comparison adapts per row.
    #[dialog_common::test]
    fn it_pushes_interval_refinements_into_the_selector() -> anyhow::Result<()> {
        // A same-type bound is pushed verbatim.
        let kind = Kind::from(Type::UnsignedInt)
            .with_interval(&Value::UnsignedInt(30), true, true)
            .expect("numeric admits an interval");
        let query = AttributeQueryAll::new(
            Term::from(the!("person/age")),
            Term::<Entity>::var("e"),
            Term::var("v").with_kind(kind),
            Term::var("cause"),
        );
        let selector = Selector::<Constrained>::try_from(&query)?;
        let lower = selector.value_lower().expect("the bound is pushed");
        assert_eq!(lower.value, Value::UnsignedInt(30));
        assert!(lower.inclusive);
        assert!(selector.value_upper().is_none());

        // An integer literal bounding float data adapts to `30.0`.
        let kind = Kind::from(Type::Float)
            .with_interval(&Value::UnsignedInt(30), false, false)
            .expect("numeric admits an interval");
        let query = AttributeQueryAll::new(
            Term::from(the!("person/age")),
            Term::<Entity>::var("e"),
            Term::var("v").with_kind(kind),
            Term::var("cause"),
        );
        let selector = Selector::<Constrained>::try_from(&query)?;
        let upper = selector.value_upper().expect("the bound is pushed");
        assert_eq!(upper.value, Value::Float(30.0));
        assert!(!upper.inclusive);
        assert!(selector.value_lower().is_none());

        // An inclusive one reaches the next float: a decimal just above 30
        // reads as `30.0` too.
        let kind = Kind::from(Type::Float)
            .with_interval(&Value::UnsignedInt(30), true, false)
            .expect("numeric admits an interval");
        let query = AttributeQueryAll::new(
            Term::from(the!("person/age")),
            Term::<Entity>::var("e"),
            Term::var("v").with_kind(kind),
            Term::var("cause"),
        );
        let selector = Selector::<Constrained>::try_from(&query)?;
        let upper = selector.value_upper().expect("the bound is pushed");
        assert_eq!(upper.value, Value::Float(30f64.next_up()));
        assert!(upper.inclusive);

        // Both sides of a two-sided interval push together.
        let kind = Kind::from(Type::UnsignedInt)
            .with_interval(&Value::UnsignedInt(10), true, true)
            .expect("numeric admits an interval")
            .with_interval(&Value::UnsignedInt(20), false, false)
            .expect("the meet keeps both bounds");
        let query = AttributeQueryAll::new(
            Term::from(the!("person/age")),
            Term::<Entity>::var("e"),
            Term::var("v").with_kind(kind),
            Term::var("cause"),
        );
        let selector = Selector::<Constrained>::try_from(&query)?;
        assert_eq!(
            selector.value_lower().expect("lower pushed").value,
            Value::UnsignedInt(10)
        );
        assert_eq!(
            selector.value_upper().expect("upper pushed").value,
            Value::UnsignedInt(20)
        );
        Ok(())
    }

    /// A string (or other non-numeric comparable) bound pushes when
    /// the kind admits exactly that one type, Datomic's
    /// `[(<= "Q" ?name)]` shape.
    #[dialog_common::test]
    fn it_pushes_string_interval_refinements_into_the_selector() -> anyhow::Result<()> {
        let kind = Kind::from(Type::String)
            .with_interval(&Value::String("Q".into()), true, true)
            .expect("string is comparable");
        let query = AttributeQueryAll::new(
            Term::from(the!("person/name")),
            Term::<Entity>::var("e"),
            Term::var("v").with_kind(kind),
            Term::var("cause"),
        );
        let selector = Selector::<Constrained>::try_from(&query)?;
        let lower = selector.value_lower().expect("the bound is pushed");
        assert_eq!(lower.value, Value::String("Q".into()));
        assert!(lower.inclusive);
        Ok(())
    }

    /// The single-comparable-type gate: a kind admitting several
    /// number types pushes its bound marked to span them all, which
    /// only a tree keying numbers in one band scans as a range (one
    /// with a band per type drops it rather than lose rows of the other
    /// types); any other multi-type kind, and an unadaptable literal,
    /// pushes no bound (no row of the scanned type satisfies it; the
    /// residual comparison filters every one).
    #[dialog_common::test]
    fn it_gates_interval_pushdown_to_single_comparable_kinds() -> anyhow::Result<()> {
        let wide = Kind::from(Primitive::NUMERIC)
            .with_interval(&Value::UnsignedInt(30), true, true)
            .expect("numeric admits an interval");
        let query = AttributeQueryAll::new(
            Term::from(the!("person/age")),
            Term::<Entity>::var("e"),
            Term::var("v").with_kind(wide),
            Term::var("cause"),
        );
        let selector = Selector::<Constrained>::try_from(&query)?;
        let lower = selector.value_lower().expect("the bound is pushed");
        assert_eq!(lower.value, Value::UnsignedInt(30));
        assert!(lower.across, "it spans every number type");
        assert!(selector.value_upper().is_none());

        // A String bound on a STRING_LIKE kind narrows the membership
        // to String (a non-numeric literal never adapts, so symbol
        // rows could never match), which makes it pushable.
        let narrowed = Kind::from(Primitive::STRING_LIKE)
            .with_interval(&Value::String("Q".into()), true, true)
            .expect("strings are comparable");
        let query = AttributeQueryAll::new(
            Term::from(the!("person/name")),
            Term::<Entity>::var("e"),
            Term::var("v").with_kind(narrowed),
            Term::var("cause"),
        );
        let selector = Selector::<Constrained>::try_from(&query)?;
        assert!(
            selector.value_lower().is_some(),
            "the narrowed membership admits only String, so the bound pushes"
        );

        // A hand-built (e.g. deserialized) kind that stayed wide must
        // still gate: a String band would drop the symbol rows it
        // admits.
        let string_like = Kind::Refined(
            Primitive::STRING_LIKE,
            Refinement {
                prefix: None,
                conforms: Conformance::default(),
                name_shape: None,
                views: Views::default(),
                among: None,
                interval: Some(Box::new(Interval {
                    value_type: Type::String,
                    lower: Some(IntervalBound {
                        encoded: encode_value_owned(&Value::String("Q".into())),
                        inclusive: true,
                    }),
                    upper: None,
                })),
            },
        );
        let query = AttributeQueryAll::new(
            Term::from(the!("person/name")),
            Term::<Entity>::var("e"),
            Term::var("v").with_kind(string_like),
            Term::var("cause"),
        );
        let selector = Selector::<Constrained>::try_from(&query)?;
        assert!(
            selector.value_lower().is_none() && selector.value_upper().is_none(),
            "a kind still admitting Symbol pushes no String bound"
        );

        let unadaptable = Kind::from(Type::UnsignedInt)
            .with_interval(&Value::Float(1.5), true, true)
            .expect("numeric admits an interval");
        let query = AttributeQueryAll::new(
            Term::from(the!("person/age")),
            Term::<Entity>::var("e"),
            Term::var("v").with_kind(unadaptable),
            Term::var("cause"),
        );
        let selector = Selector::<Constrained>::try_from(&query)?;
        assert!(
            selector.value_lower().is_none() && selector.value_upper().is_none(),
            "a literal that cannot adapt losslessly pushes nothing"
        );

        // Defense in depth: `with_interval` can no longer construct a
        // kind whose interval type disagrees with its membership (the
        // meet is empty), but a hand-built or deserialized kind still
        // can — the adaptation gate must hold on its own.
        let cross_type = Kind::Refined(
            Primitive::from(Type::Symbol),
            Refinement {
                prefix: None,
                conforms: Conformance::default(),
                name_shape: None,
                views: Views::default(),
                among: None,
                interval: Some(Box::new(Interval {
                    value_type: Type::String,
                    lower: Some(IntervalBound {
                        encoded: encode_value_owned(&Value::String("Q".into())),
                        inclusive: true,
                    }),
                    upper: None,
                })),
            },
        );
        let query = AttributeQueryAll::new(
            Term::from(the!("tag/kind")),
            Term::<Entity>::var("e"),
            Term::var("v").with_kind(cross_type),
            Term::var("cause"),
        );
        let selector = Selector::<Constrained>::try_from(&query)?;
        assert!(
            selector.value_lower().is_none() && selector.value_upper().is_none(),
            "a string literal never adapts to a symbol column"
        );
        Ok(())
    }

    /// A pushed interval bound scans the right rows from a real tree,
    /// bound-equal rows included.
    #[dialog_common::test]
    async fn it_scans_with_pushed_interval_bounds() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        branch
            .transaction()
            .assert(the!("person/age").of(Entity::new()?).is(10u64))
            .assert(the!("person/age").of(Entity::new()?).is(30u64))
            .assert(the!("person/age").of(Entity::new()?).is(50u64))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let kind = Kind::from(Type::UnsignedInt)
            .with_interval(&Value::UnsignedInt(30), true, true)
            .expect("numeric admits an interval");
        let query = AttributeQueryAll::new(
            Term::from(the!("person/age")),
            Term::<Entity>::var("e"),
            Term::var("v").with_kind(kind),
            Term::var("cause"),
        );

        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
        let results = query.perform(&source).try_vec().await?;
        let values: Vec<&Value> = results.iter().map(|fact| fact.is()).collect();
        assert_eq!(values.len(), 2, "10 is below the bound");
        assert!(
            values.contains(&&Value::UnsignedInt(30)),
            "the range starts at the inclusive bound"
        );
        assert!(values.contains(&&Value::UnsignedInt(50)));
        Ok(())
    }

    /// A pushed string bound scans the right rows from a real tree —
    /// the Datomic `[(<= "Q" ?name)]` example, index-accelerated.
    #[dialog_common::test]
    async fn it_scans_with_pushed_string_bounds() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        branch
            .transaction()
            .assert(
                the!("person/name")
                    .of(Entity::new()?)
                    .is("Alice".to_string()),
            )
            .assert(
                the!("person/name")
                    .of(Entity::new()?)
                    .is("Quinn".to_string()),
            )
            .assert(the!("person/name").of(Entity::new()?).is("Zed".to_string()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let kind = Kind::from(Type::String)
            .with_interval(&Value::String("Q".into()), true, true)
            .expect("string is comparable");
        let query = AttributeQueryAll::new(
            Term::from(the!("person/name")),
            Term::<Entity>::var("e"),
            Term::var("v").with_kind(kind),
            Term::var("cause"),
        );

        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
        let results = query.perform(&source).try_vec().await?;
        let values: Vec<&Value> = results.iter().map(|fact| fact.is()).collect();
        assert_eq!(values.len(), 2, "Alice sorts below the bound");
        assert!(values.contains(&&Value::String("Quinn".into())));
        assert!(values.contains(&&Value::String("Zed".into())));
        Ok(())
    }

    /// A constant names a number, not a spelling: the store keys every
    /// number in one band, so the integer `+41` and the float `41.0` find
    /// the natural `41`, and a negative or fractional constant finds
    /// nothing there.
    #[dialog_common::test]
    async fn it_finds_a_number_by_a_constant_of_another_type() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        branch
            .transaction()
            .assert(the!("person/age").of(Entity::new()?).is(41u64))
            .assert(the!("person/score").of(Entity::new()?).is(4.3f64))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        // A constant finds the rows of its number, whatever type holds
        // it: neither the integer 4 nor the float 4.0 is the stored 4.3
        // (#1145).
        for (attribute, constant, found) in [
            ("person/age", Value::UnsignedInt(41), 1),
            ("person/age", Value::SignedInt(41), 1),
            ("person/age", Value::Float(41.0), 1),
            ("person/age", Value::SignedInt(-41), 0),
            ("person/age", Value::Float(41.5), 0),
            ("person/score", Value::UnsignedInt(4), 0),
            ("person/score", Value::SignedInt(4), 0),
            ("person/score", Value::Float(4.3), 1),
            ("person/score", Value::Float(4.0), 0),
            ("person/score", Value::UnsignedInt(5), 0),
        ] {
            let the: Relation = attribute.parse()?;
            let query = AttributeQueryAll::new(
                Term::from(the),
                Term::<Entity>::var("e"),
                Term::Constant(constant.clone()),
                Term::var("cause"),
            );
            let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
            let results = query.perform(&source).try_vec().await?;
            assert_eq!(results.len(), found, "{attribute} is {constant:?}");
        }
        Ok(())
    }

    /// The cardinality-one read finds a number by a constant of another
    /// type too: the election over `(attribute, entity)` compares values,
    /// and `+41` and `41.0` are the natural `41`.
    #[dialog_common::test]
    async fn it_elects_a_number_by_a_constant_of_another_type() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let person = Entity::new()?;
        branch
            .transaction()
            .assert(the!("person/age").of(person.clone()).is(41u64))
            .assert(the!("person/score").of(person.clone()).is(4.3f64))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        for (attribute, constant, found) in [
            ("person/age", Value::SignedInt(41), 1),
            ("person/age", Value::Float(41.0), 1),
            ("person/age", Value::Float(41.5), 0),
            ("person/score", Value::SignedInt(4), 0),
            ("person/score", Value::Float(4.3), 1),
            ("person/score", Value::Float(4.0), 0),
            ("person/score", Value::UnsignedInt(5), 0),
        ] {
            let the: Relation = attribute.parse()?;
            for of in [Term::<Entity>::var("e"), Term::from(person.clone())] {
                let bound = of.is_constant();
                let query = DynamicAttributeQuery::new(
                    Term::from(the.clone()),
                    of,
                    Term::Constant(constant.clone()),
                    Term::var("cause"),
                    Some(Cardinality::One),
                );
                let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
                let results = query.perform(&source).try_vec().await?;
                assert_eq!(
                    results.len(),
                    found,
                    "{attribute} is {constant:?}, entity bound: {bound}"
                );
            }
        }
        Ok(())
    }

    /// Mixed numeric rows under a NUMERIC-wide kind: the interval is
    /// pushed as one scan across the number band, which orders every
    /// number by value whatever type wrote it, so the natural `5` and
    /// the float `2.5` pass a bound of `>= 1` and the integer `-3` does
    /// not — and the scan produces no false negatives.
    #[dialog_common::test]
    async fn it_keeps_mixed_numeric_rows_without_single_type_kind() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        branch
            .transaction()
            .assert(the!("score/value").of(Entity::new()?).is(5u64))
            .assert(the!("score/value").of(Entity::new()?).is(2.5f64))
            .assert(the!("score/value").of(Entity::new()?).is(-3i64))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let wide = Kind::from(Primitive::NUMERIC)
            .with_interval(&Value::UnsignedInt(1), true, true)
            .expect("numeric admits an interval");
        let query = AttributeQueryAll::new(
            Term::from(the!("score/value")),
            Term::<Entity>::var("e"),
            Term::var("v").with_kind(wide),
            Term::var("cause"),
        );

        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
        let results = query.perform(&source).try_vec().await?;
        let mut values: Vec<Value> = results.iter().map(|fact| fact.is().clone()).collect();
        values.sort_by_key(|value| format!("{value:?}"));
        assert_eq!(
            values,
            vec![Value::Float(2.5), Value::UnsignedInt(5)],
            "every number at or above 1 passes, whatever type wrote it"
        );
        Ok(())
    }

    /// A prefix refinement whose kind still admits Symbol (or Entity)
    /// lexical forms must NOT be pushed into the scan: the pushed range
    /// brackets only the inline String band of the VAE index, and the scan
    /// is the row generator, so a symbol row the refinement admits would be
    /// silently dropped with nothing downstream able to restore it.
    /// A domain scan with a name-shape-refined `the` variable
    /// yields only the matching shape, excluding the other half of
    /// a mixed domain. Pinning a shape is for premises that want
    /// one half; a consumer of both halves leaves the shape
    /// unpinned — one scan, classified per row downstream (the
    /// facts-layer `Directory`/`Sequence` `admit` split).
    #[dialog_common::test]
    async fn it_filters_domain_scans_by_name_shape() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let list = Entity::new()?;
        // One domain, both name shapes: a dictionary entry and an
        // ordered member. A position name is uppercase, outside the
        // `the!` notation, so it is composed at runtime.
        let member = Relation::from(CorpusRelation::try_from("todo.list/N".to_string())?);
        branch
            .transaction()
            .assert(
                the!("todo.list/title")
                    .of(list.clone())
                    .is("Groceries".to_string()),
            )
            .assert(member.of(list.clone()).is("Milk".to_string()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
        let scan = |shape: NameShape| {
            let kind = Kind::from(Type::Symbol)
                .with_prefix("todo.list/")
                .expect("symbol is textual")
                .with_name_shape(shape)
                .expect("shapes compose with prefixes");
            AttributeQueryAll::new(
                Term::<Relation>::var("a").with_kind(kind),
                Term::<Entity>::var("e"),
                Term::var("v"),
                Term::var("cause"),
            )
        };

        let members = scan(NameShape::Position).perform(&source).try_vec().await?;
        assert_eq!(members.len(), 1, "only the position-named member matches");
        assert_eq!(members[0].is(), &Value::String("Milk".to_string()));

        let entries = scan(NameShape::Symbol).perform(&source).try_vec().await?;
        assert_eq!(entries.len(), 1, "only the symbol-named entry matches");
        assert_eq!(entries[0].is(), &Value::String("Groceries".to_string()));

        Ok(())
    }

    /// A name-shape refinement survives a JSON round trip and still
    /// drives the scan. This is the `/query` endpoint's path: a
    /// request body carries `Term`s, and a term serializes its full
    /// `type_system::Type` — so a keyed-collection query (a domain
    /// prefix plus a name shape) is expressible over the wire
    /// without the stored `AttributeDescriptor` declaring it.
    #[dialog_common::test]
    async fn it_preserves_a_name_shape_scan_across_a_json_round_trip() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let list = Entity::new()?;
        // One domain, both name shapes: a dictionary entry plus two
        // ordered members. Position names are uppercase, outside the
        // `the!` notation, so they are composed at runtime.
        let first = Relation::from(CorpusRelation::try_from("todo.list/N".to_string())?);
        let second = Relation::from(CorpusRelation::try_from("todo.list/N5".to_string())?);
        branch
            .transaction()
            .assert(
                the!("todo.list/title")
                    .of(list.clone())
                    .is("Groceries".to_string()),
            )
            .assert(first.of(list.clone()).is("Milk".to_string()))
            .assert(second.of(list.clone()).is("Bread".to_string()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());

        let scan = |shape: NameShape| -> anyhow::Result<AttributeQueryAll> {
            let kind = Kind::from(Type::Symbol)
                .with_prefix("todo.list/")
                .expect("symbol is textual")
                .with_name_shape(shape)
                .expect("shapes compose with prefixes");
            let term: Term<Relation> = Term::<Relation>::var("a").with_kind(kind);
            let restored: Term<Relation> = serde_json::from_str(&serde_json::to_string(&term)?)?;
            assert_eq!(restored, term, "the refined term survives the round trip");
            Ok(AttributeQueryAll::new(
                restored,
                Term::<Entity>::var("e"),
                Term::var("v"),
                Term::var("cause"),
            ))
        };

        let members = scan(NameShape::Position)?
            .perform(&source)
            .try_vec()
            .await?;
        // `Value` has no `Ord`, so compare the rendered forms.
        let mut ordered: Vec<String> = members
            .iter()
            .map(|row| format!("{:?}", row.is()))
            .collect();
        ordered.sort();
        assert_eq!(
            ordered,
            vec![
                format!("{:?}", Value::String("Bread".to_string())),
                format!("{:?}", Value::String("Milk".to_string())),
            ],
            "the ordered half, after the wire hop"
        );

        let entries = scan(NameShape::Symbol)?.perform(&source).try_vec().await?;
        assert_eq!(entries.len(), 1, "only the symbol-named entry matches");
        assert_eq!(entries[0].is(), &Value::String("Groceries".to_string()));

        Ok(())
    }

    #[dialog_common::test]
    async fn it_keeps_symbol_matches_under_prefix_pushdown() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let e = Entity::new()?;
        let symbol = CorpusRelation::try_from("user/name".to_string())?;
        branch
            .transaction()
            .assert(the!("tag/kind").of(e.clone()).is(symbol))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        // The kind a `starts-with` constraint stamps onto a symbol-valued
        // variable: Symbol membership refined by the prefix.
        let value_kind = Kind::from(Type::Symbol)
            .with_prefix("user/")
            .expect("symbol is textual");
        let query = AttributeQueryAll::new(
            Term::from(the!("tag/kind")),
            Term::<Entity>::var("e"),
            Term::var("v").with_kind(value_kind),
            Term::var("cause"),
        );

        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
        let results = query.perform(&source).try_vec().await?;
        assert_eq!(
            results.len(),
            1,
            "a symbol admitted by the refinement must be scanned"
        );
        assert_eq!(
            results[0].is(),
            &Value::Symbol("user/name".to_string().try_into()?)
        );
        Ok(())
    }

    #[dialog_common::test]
    async fn it_scans_with_all_variables() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice = Entity::new()?;

        branch
            .transaction()
            .assert(
                the!("person/name")
                    .of(alice.clone())
                    .is("Alice".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let query = AttributeQueryAll::new(
            Term::from(the!("person/name")),
            Term::var("person"),
            Term::var("name"),
            Term::var("cause"),
        );

        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
        let results = query.perform(&source).try_vec().await?;

        assert_eq!(results.len(), 1);
        assert_eq!(results[0].of(), &alice);
        assert_eq!(results[0].is(), &Value::String("Alice".to_string()));

        Ok(())
    }

    /// A constant layer constrains a scan whose every other term is a
    /// variable: it converts to a selector reading that layer alone,
    /// where without it there is nothing to scan by.
    #[dialog_common::test]
    fn it_constrains_a_scan_by_a_constant_layer_alone() -> anyhow::Result<()> {
        let control: Entity = "control:".parse()?;
        let everything = AttributeQueryAll::new(
            Term::var("the"),
            Term::var("of"),
            Term::var("is"),
            Term::var("cause"),
        );
        assert!(matches!(
            Selector::<Constrained>::try_from(&everything),
            Err(EvaluationError::EmptySelector { .. })
        ));
        let layer = everything.with_layer(Term::from(control.clone()));
        let selector = Selector::<Constrained>::try_from(&layer)?;
        assert_eq!(selector.layer(), Some(&control));
        assert_eq!(selector.entity(), None);
        assert_eq!(selector.attribute(), None);
        assert_eq!(selector.value(), None);
        Ok(())
    }

    /// A scan with every term a variable but a constant layer reads every
    /// row of that layer and nothing of any other: of the primary, every
    /// fact the tree holds; of a layer the store does not hold, nothing.
    #[dialog_common::test]
    async fn it_scans_a_whole_layer() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let alice = Entity::new()?;
        branch
            .transaction()
            .assert(
                the!("person/name")
                    .of(alice.clone())
                    .is("Alice".to_string()),
            )
            .assert(the!("person/age").of(alice.clone()).is(42u32))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let scan = |layer: &str| -> anyhow::Result<AttributeQueryAll> {
            Ok(AttributeQueryAll::new(
                Term::var("the"),
                Term::var("of"),
                Term::var("is"),
                Term::blank(),
            )
            .with_layer(Term::from(layer.parse::<Entity>()?)))
        };
        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());

        let rows = scan("memory:")?.perform(&source).try_vec().await?;
        let mut read: Vec<String> = rows
            .iter()
            .filter(|row| row.of() == &alice)
            .map(|row| row.the().to_string())
            .collect();
        read.sort();
        assert_eq!(
            read,
            vec!["person/age".to_string(), "person/name".to_string()]
        );

        let rows = scan("control:")?.perform(&source).try_vec().await?;
        assert!(rows.is_empty(), "the primary holds no row of control:");
        Ok(())
    }

    /// An *optional* `is` whose variable was pre-bound to a value the
    /// entity does not have must not emit an Absent fallback. The
    /// value-keyed scan finds nothing equal to the pinned value, but
    /// that is a value *mismatch*, not absence: the attribute exists
    /// with a different value. Before the fix, the fallback fired and
    /// tried to bind the already-Present `is` variable to Absent,
    /// which errors and aborts the stream.
    #[dialog_common::test]
    async fn it_does_not_emit_absent_on_optional_value_mismatch() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let bob = Entity::new()?;

        // Bob HAS a nickname, but it is "Bobby".
        branch
            .transaction()
            .assert(
                the!("person/nickname")
                    .of(bob.clone())
                    .is("Bobby".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let optional_is: Term<Any> = Term::<Option<String>>::var("nickname").into();
        let query = AttributeQueryAll::new(
            Term::from(the!("person/nickname")),
            Term::from(bob.clone()),
            optional_is.clone(),
            Term::var("cause"),
        );

        // An earlier premise pinned ?nickname to "Ali", not Bob's.
        let mut seed = Match::new();
        seed.bind(&optional_is, Value::from("Ali".to_string()))?;

        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
        let results =
            Selection::try_vec(Application::evaluate(query, seed.seed(), &source)).await?;

        assert_eq!(
            results.len(),
            0,
            "a value mismatch on an optional field is not absence: no Absent fallback"
        );

        Ok(())
    }

    #[dialog_common::test]
    async fn it_scans_with_constant_entity() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice = Entity::new()?;
        let bob = Entity::new()?;

        branch
            .transaction()
            .assert(
                the!("person/name")
                    .of(alice.clone())
                    .is("Alice".to_string()),
            )
            .assert(the!("person/name").of(bob.clone()).is("Bob".to_string()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let query = AttributeQueryAll::new(
            Term::from(the!("person/name")),
            Term::from(alice.clone()),
            Term::var("name"),
            Term::var("cause"),
        );

        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
        let results = query.perform(&source).try_vec().await?;

        assert_eq!(results.len(), 1);
        assert_eq!(results[0].of(), &alice);
        assert_eq!(results[0].is(), &Value::String("Alice".to_string()));

        Ok(())
    }

    #[dialog_common::test]
    async fn it_returns_multiple_values() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice = Entity::new()?;

        branch
            .transaction()
            .assert(
                the!("person/name")
                    .of(alice.clone())
                    .is("Alice".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        branch
            .transaction()
            .assert(
                the!("person/name")
                    .of(alice.clone())
                    .is("Alicia".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let query = AttributeQueryAll::new(
            Term::from(the!("person/name")),
            Term::from(alice.clone()),
            Term::var("name"),
            Term::var("cause"),
        );

        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
        let results = query.perform(&source).try_vec().await?;

        assert_eq!(
            results.len(),
            2,
            "AttributeQueryAll should return all values, not just the winner"
        );

        Ok(())
    }

    #[dialog_common::test]
    async fn it_scans_with_constant_value() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice = Entity::new()?;

        branch
            .transaction()
            .assert(
                the!("person/name")
                    .of(alice.clone())
                    .is("Alice".to_string()),
            )
            .assert(
                the!("person/name")
                    .of(alice.clone())
                    .is("Alicia".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let query = AttributeQueryAll::new(
            Term::from(the!("person/name")),
            Term::var("person"),
            Term::constant("Alice".to_string()),
            Term::var("cause"),
        );

        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
        let results = query.perform(&source).try_vec().await?;

        assert_eq!(results.len(), 1);
        assert_eq!(results[0].is(), &Value::String("Alice".to_string()));

        Ok(())
    }

    /// `AttributeQueryAll::schema()` declares the `the` slot as
    /// a singleton primitive over `Symbol`.
    #[dialog_common::test]
    fn schema_the_slot_is_primitive_symbol() {
        let query = AttributeQueryAll::new(
            Term::var("the"),
            Term::var("of"),
            Term::var("is"),
            Term::var("cause"),
        );
        let schema = query.schema();
        let the = schema.get("the").expect("the field present");
        let content = the.content_type().expect("symbol kind present");
        assert!(!content.is_optional());
        assert_eq!(content.as_value_type(), Some(Type::Symbol));
        assert!(matches!(content, Kind::Primitive(_)));
    }

    /// `AttributeQueryAll::schema()` declares the `of` slot as
    /// a singleton primitive over `Entity`.
    #[dialog_common::test]
    fn schema_of_slot_is_primitive_entity() {
        let query = AttributeQueryAll::new(
            Term::var("the"),
            Term::var("of"),
            Term::var("is"),
            Term::var("cause"),
        );
        let schema = query.schema();
        let of = schema.get("of").expect("of field present");
        let content = of.content_type().expect("entity kind present");
        assert_eq!(content.as_value_type(), Some(Type::Entity));
    }

    /// `AttributeQueryAll::schema()` declares the `is` slot as
    /// `None` (unknown) when the term carries no static info;
    /// the unifier narrows at rule-compile time.
    #[dialog_common::test]
    fn schema_is_slot_is_unknown_when_untyped() {
        let query = AttributeQueryAll::new(
            Term::var("the"),
            Term::var("of"),
            Term::var("is"),
            Term::var("cause"),
        );
        let schema = query.schema();
        let is = schema.get("is").expect("is field present");
        assert!(
            is.content_type().is_none(),
            "untyped `is` term should yield unknown content_type"
        );
    }

    #[dialog_common::test]
    async fn it_keeps_a_scan_that_reads_a_value_range_out_of_a_merge_join() -> anyhow::Result<()> {
        use crate::attribute::query::AttributeQuery;
        use crate::planner::Planner;
        use crate::{Cardinality, Environment, Premise, Proposition};
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let mut tx = branch.transaction();
        for i in 0..200u64 {
            let entity: Entity = format!("id:thing-{i:03}").parse()?;
            tx = tx
                .assert(the!("thing/a").of(entity.clone()).is(1000.0 - i as f64))
                .assert(the!("thing/b").of(entity.clone()).is(i as f64));
        }
        tx.commit().publish().perform(&operator).await?;
        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
        let kind = Kind::from(Type::Float)
            .with_interval(&Value::Float(0.0), true, true)
            .expect("a float takes a bound");
        let scan = |the, name: &str| {
            AttributeQuery::new(
                Term::from(the),
                Term::<Entity>::var("this"),
                Term::var(name).with_kind(kind.clone()),
                Term::blank(),
                Some(Cardinality::Many),
            )
        };
        let plan = Planner::from(vec![
            Premise::Assert(Proposition::Attribute(Box::new(scan(the!("thing/a"), "a")))),
            Premise::Assert(Proposition::Attribute(Box::new(scan(the!("thing/b"), "b")))),
        ])
        .plan(&Environment::new())?;
        let rows = Selection::try_vec(plan.evaluate(Match::new().seed(), &source)).await?;
        assert_eq!(rows.len(), 200, "an entity with both attributes is a row");
        Ok(())
    }

    /// A scan whose value is pinned under `float:32` reads the interval of
    /// stored numbers that read as the pin, in value order: several
    /// stored numbers, each with its entities. It is not sorted on the
    /// entity, so it is no input of a merge join on the entity, whether
    /// the pin is written in the scan or bound by the row it is probed
    /// with. Merged, the entities stored under the second number were
    /// dropped (#1071).
    #[dialog_common::test]
    async fn it_keeps_a_value_pinned_under_a_sized_float_out_of_a_merge_join() -> anyhow::Result<()>
    {
        use crate::attribute::query::AttributeQuery;
        use crate::planner::Planner;
        use crate::{Cardinality, Environment, Premise, Proposition};
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let widened = f64::from(0.1f32);
        let mut tx = branch.transaction();
        for i in 0..200u64 {
            let entity: Entity = format!("id:thing-{i:03}").parse()?;
            let a = if i % 2 == 0 { 0.1 } else { widened };
            tx = tx
                .assert(the!("float-pin/a").of(entity.clone()).is(a))
                .assert(the!("float-pin/b").of(entity.clone()).is(i as f64));
        }
        tx.commit().publish().perform(&operator).await?;
        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
        let float32 = Kind::from(Type::F32);
        let pin = float32
            .pin(&Value::Float(widened))
            .expect("float:32 pins its own number");
        let scan = |the, is: Term<Any>| {
            Premise::Assert(Proposition::Attribute(Box::new(AttributeQuery::new(
                Term::from(the),
                Term::<Entity>::var("this"),
                is,
                Term::blank(),
                Some(Cardinality::One),
            ))))
        };
        // The pin written in the scan, as a rule stores a number written
        // out where a `float:32` value stands.
        let plan = Planner::from(vec![
            scan(the!("float-pin/a"), Term::<Any>::blank().with_kind(pin)),
            scan(the!("float-pin/b"), Term::var("b")),
        ])
        .plan(&Environment::new())?;
        let rows = Selection::try_vec(plan.evaluate(Match::new().seed(), &source)).await?;
        assert_eq!(rows.len(), 200, "every entity reads as the pin");
        // The pin bound by the row the scans are probed with.
        let mut bound = Environment::new();
        bound.add("v");
        let plan = Planner::from(vec![
            scan(the!("float-pin/a"), Term::var("v").with_kind(float32)),
            scan(the!("float-pin/b"), Term::var("b")),
        ])
        .plan(&bound)?;
        let mut row = Match::new();
        row.bind(&Term::<Any>::var("v"), Value::Float(0.1))?;
        let rows = Selection::try_vec(plan.evaluate(row.seed(), &source)).await?;
        assert_eq!(rows.len(), 200, "every entity reads as the bound value");
        Ok(())
    }

    #[dialog_common::test]
    async fn it_keeps_an_interval_with_no_comparison_as_the_filter_of_its_scan()
    -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        branch
            .transaction()
            .assert(the!("person/age").of(Entity::new()?).is(10u64))
            .assert(the!("person/age").of(Entity::new()?).is(30u64))
            .assert(the!("person/age").of(Entity::new()?).is(50u64))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.rekey_storage(0).perform(&operator).await?;
        let kind = Kind::from(Type::UnsignedInt)
            .with_interval(&Value::UnsignedInt(30), true, true)
            .expect("numeric admits an interval");
        let query = AttributeQueryAll::new(
            Term::from(the!("person/age")),
            Term::<Entity>::var("e"),
            Term::var("v").with_kind(kind),
            Term::var("cause"),
        );
        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
        let results = query.perform(&source).try_vec().await?;
        assert_eq!(results.len(), 2, "10 is below the bound");
        Ok(())
    }
}

/// The layer term of a scan, held boxed and only when it is not blank,
/// and read and written on the wire as the term itself, blank included.
mod boxed_layer {
    use crate::types::EntityType;
    use crate::{Entity, Term, Value};
    use std::sync::LazyLock;

    /// The blank layer term a scan without `in:` reads as.
    pub(super) static BLANK: LazyLock<Term<Entity>> = LazyLock::new(Term::blank);

    /// The blank `deduced:` term a read that does not ask reads as.
    pub(super) static BLANK_DEDUCED: LazyLock<Term<bool>> = LazyLock::new(Term::blank);

    /// The constant `deduced: false`, the term every scan of a concept's
    /// stored claims carries.
    static WRITTEN: LazyLock<Term<bool>> = LazyLock::new(|| Term::from(false));

    /// The constant `deduced: true`.
    static INFERRED: LazyLock<Term<bool>> = LazyLock::new(|| Term::from(true));

    /// What a scan holds boxed: its layer, and its `deduced:` term when
    /// that is [`Deduced::Named`] (the plain blank otherwise).
    #[derive(Debug, Clone, PartialEq, Eq, Hash)]
    pub(super) struct Extent {
        pub(super) layer: Term<Entity>,
        pub(super) deduced: Term<bool>,
    }

    /// A scan's `deduced:` term, as a byte: a constant by its value, so
    /// the scans a concept reads its stored claims by (each `deduced:
    /// false`) are built as cheaply as before the term existed, and any
    /// other term in the scan's [`Extent`].
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
    pub(super) enum Deduced {
        /// The plain blank: a read that does not ask.
        Blank,
        /// `false`: written facts alone.
        Written,
        /// `true`: deduced facts alone.
        Inferred,
        /// A variable, or a blank of another shape than the plain one,
        /// held in the scan's extent.
        Named,
    }

    impl Deduced {
        /// How a scan holds `deduced`.
        pub(super) fn of(deduced: &Term<bool>) -> Self {
            match deduced {
                Term::Constant(Value::Boolean(false)) => Deduced::Written,
                Term::Constant(Value::Boolean(true)) => Deduced::Inferred,
                Term::Variable { name: Some(_), .. } => Deduced::Named,
                _ if *deduced == *BLANK_DEDUCED => Deduced::Blank,
                _ => Deduced::Named,
            }
        }

        /// The term this stands for, reading a named one from `extent`.
        pub(super) fn term(self, extent: Option<&Extent>) -> &Term<bool> {
            match (self, extent) {
                (Deduced::Written, _) => &WRITTEN,
                (Deduced::Inferred, _) => &INFERRED,
                (Deduced::Named, Some(extent)) => &extent.deduced,
                _ => &BLANK_DEDUCED,
            }
        }
    }

    /// Whether `deduced` is the plain blank a read that does not ask
    /// carries, which is not spelled.
    pub(super) fn plain_blank(deduced: &&Term<bool>) -> bool {
        **deduced == *BLANK_DEDUCED
    }

    /// `layer` and `deduced` as a scan holds them: boxed only when the
    /// layer is not the blank or `deduced` is neither the plain blank nor
    /// a constant.
    pub(super) fn extent(
        layer: Term<Entity>,
        deduced: Term<bool>,
    ) -> (Option<Box<Extent>>, Deduced) {
        let tag = Deduced::of(&deduced);
        let extent = match (held(layer), tag) {
            (None, Deduced::Named) => Some(Box::new(Extent {
                layer: BLANK.clone(),
                deduced,
            })),
            (None, _) => None,
            (Some(layer), Deduced::Named) => Some(Box::new(Extent { layer, deduced })),
            (Some(layer), _) => Some(Box::new(Extent {
                layer,
                deduced: BLANK_DEDUCED.clone(),
            })),
        };
        (extent, tag)
    }

    /// `layer` as a scan without a variable `deduced:` holds it: `None`
    /// for the blank term.
    pub(super) fn layered(layer: Term<Entity>) -> Option<Box<Extent>> {
        held(layer).map(|layer| {
            Box::new(Extent {
                layer,
                deduced: BLANK_DEDUCED.clone(),
            })
        })
    }

    /// `layer`, unless it is the blank term, which a scan does not hold.
    /// Asked each time a scan is resolved against a row, so it matches
    /// the blank term's shape rather than comparing with [`BLANK`].
    fn held(layer: Term<Entity>) -> Option<Term<Entity>> {
        match &layer {
            Term::Variable {
                name: None,
                descriptor,
            } if *descriptor == EntityType::default() => None,
            _ => Some(layer),
        }
    }
}
