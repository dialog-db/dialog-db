/// Adornment types for parameter binding pattern caching.
pub mod adornment;
/// Affected-entity discovery for incremental maintenance.
pub mod affected;
/// Semi-naive fixpoint evaluation for recursive concepts.
pub mod fixpoint;
/// Which recursions end by themselves, and when one that may not is
/// stopped.
pub mod growth;
#[cfg(test)]
mod invariants;
/// How concept reads nest to any depth on a bounded stack.
pub mod nesting;
/// Shared, branch-owned plan cache keyed by (rule identity, adornment).
mod plan_cache;
/// Per-concept rule management with adornment-keyed plan caching.
pub mod rules;

use crate::dependencies::Yielded;
pub use plan_cache::{PLAN_CACHE_CAPACITY, PlanCache};
pub use rules::{ConceptRules, Exact, Installed};

use std::fmt;

use crate::attribute::The;
use crate::attribute::layer::by_place;
use crate::attribute::query::all::{pushes_interval, read_kind};
use crate::concept::descriptor::{ConceptDescriptor, ConceptFieldDescriptor};
use crate::corpus::{CorpusRelation, Type, Value};
use crate::matching;
use crate::pattern::{self, Pattern};
use crate::planner::{Conjunction, Disjunction, Plan, Ranges, RelativeBound};
use crate::recall::Recall;
#[cfg(test)]
use crate::recall::evaluations;
use crate::rule::analyzer::disjoint;
use crate::rule::body;
use crate::rule::deductive::within::{LAYER, Within};
use crate::rule::deductive::{DeductiveRule, names_onto};
use crate::rule::write::Elect;
use crate::schema::{CONCEPT_OVERHEAD, RANGE_SCAN_COST};
use crate::selection::{Layers, Selection, Standing};
use crate::selective::{Ranking, Selective};
use crate::source::{LeaveOut, SelectRules, Unplaced};
use crate::stream::{fork_stream, stream_select};
use crate::term::Buffered;
use crate::type_system::{Primitive, Type as Kind};
use crate::types::Any;
use crate::{
    Binding, Cardinality, Environment, EvaluationError, Match, Parameters, Requirement, Schema,
    Term, try_stream,
};
use dialog_capability::Provider;
use dialog_corpus::{Entity, LayerId, encode_value_owned, memory_layer};
use futures_util::future::join;
use futures_util::{Stream, StreamExt, TryStreamExt, stream};
use nesting::{Descent, Identity, Input, Nested};
use serde::{Deserialize, Serialize};
use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, hash_map};
use std::fmt::Display;
use std::future;
use std::mem;
use std::pin::Pin;
use std::ptr;
use std::sync::Arc;
use std::sync::LazyLock;
use std::sync::Mutex;
use std::task::{Context, Poll};

/// Extract a Match with parameter names from a Match with user
/// variable names. Maps values from user-specified variable names
/// to internal parameter names for scoped evaluation. Both Present
/// and Absent bindings are propagated.
///
/// Parameters are bound by name: a concept's parameter variables are
/// untyped (`Term::var`), so no kind check applies to them.
fn extract_parameters(source: &Match, terms: &Parameters) -> Result<Match, EvaluationError> {
    let mut matched = Match::for_scope_of(source);

    // A number written out, a constant here or one the caller's row holds
    // written, enters the scope written: compared by the number it is
    // wherever a read in the scope meets it (#1145). It is bound after the
    // rest, into a frame of its own, which a scope of none never makes.
    let mut writes = false;
    let holds = source.writes();
    for (param_name, user_param) in terms.iter() {
        match user_param {
            // The slot moves in as it is: a value the caller's row holds in
            // place is not hydrated to enter the scope. Unbound is expected
            // here: the user supplied a placeholder term (e.g.
            // `Term::var("alice")` in `Query<Person> { this: ..., ... }`)
            // that the concept query is about to bind; downstream
            // evaluation fills it in.
            Term::Variable {
                name: Some(name), ..
            } => {
                if holds && source.written(name) {
                    writes = true;
                    continue;
                }
                matched.bind_param(param_name, source, name)?;
            }
            Term::Constant(
                Value::UnsignedInt(_) | Value::SignedInt(_) | Value::Float(_) | Value::Decimal(_),
            ) => writes = true,
            Term::Constant(value) => {
                matched.bind_variable(param_name, None, value.clone())?;
            }
            Term::Variable { name: None, .. } => {}
        }
    }
    if writes {
        matched.bind_written(terms.iter().filter_map(|(param_name, term)| {
            let value = match term {
                Term::Constant(value) if value.data_type().is_number() => value.clone(),
                Term::Variable {
                    name: Some(name), ..
                } if source.written(name) => source.value_of(name)?.clone(),
                _ => return None,
            };
            Some((Arc::<str>::from(param_name.as_str()), value))
        }));
    }

    Ok(matched)
}

/// The type the caller's value term reads through, as a stored scan's does
/// ([`read_kind`]): a variable's, a blank's included, or a constant's. An
/// attribute's type is part of which attribute it is, so to a term of a type
/// a value of another type is a fact of another attribute: it takes no part
/// in an election and does not make the entity one that has a value. `None`
/// reads every value.
fn lens(terms: &Parameters) -> Option<Kind> {
    read_kind(terms.get(ConceptDescriptor::VALUE)?)
}

/// The type the field of an attribute concept declares, when it
/// declares one. A rule concludes a relation whatever type its head
/// declares, so what the read's own type does not read is no fact of
/// the attribute it asks for, as it is no fact of a stored one: the
/// stored scan reads through the type, and every derived candidate is
/// read through it here ([`read_as`]).
fn declared(predicate: &ConceptDescriptor) -> Option<Kind> {
    predicate
        .attribute_field()?
        .1
        .content_type()
        .map(Kind::from)
}

/// The number written out that `row`, a caller of a read over `terms`, asks
/// its attribute for, if any: it is met by the number stored or concluded,
/// not by what the field's type reads that as ([`matching::Asked`]).
fn written_out(terms: &Parameters, row: &Match) -> Option<Value> {
    written_as(terms.get(ConceptDescriptor::VALUE)?, row)
}

/// [`written_out`] of the attribute's own term.
fn written_as(term: &Term<Any>, row: &Match) -> Option<Value> {
    let value = match term {
        Term::Constant(value) => value,
        Term::Variable {
            name: Some(name), ..
        } if row.written(name) => row.value_of(name)?,
        Term::Variable { .. } => return None,
    };
    value.data_type().is_number().then(|| value.clone())
}

/// `value` as `kind` reads it, in place, as a scan reads a stored
/// fact ([`Kind::view`]): `false` when `kind` does not read it at all.
/// A value that already inhabits a primitive kind is left as it is.
fn read_as(kind: &Kind, value: &mut Value) -> bool {
    if matches!(kind, Kind::Primitive(_)) && kind.admits(value) {
        return true;
    }
    match kind.view(mem::replace(value, Value::Boolean(false))) {
        Some(viewed) => {
            *value = viewed;
            true
        }
        None => false,
    }
}

/// [`read_as`] for the value `row` binds to the concept's field:
/// `false` when `kind` does not read it. A row that binds no value, or
/// binds it absent, is left to the caller's terms. The value is read
/// in place, and copied only when `kind` has to view it.
fn read_bound_as(kind: &Kind, row: &mut Match, stored: bool) -> Result<bool, EvaluationError> {
    match row.view(ConceptDescriptor::VALUE) {
        None | Some(None) => return Ok(true),
        Some(Some(view)) => {
            if let Kind::Primitive(primitive) = kind
                && primitive.contains(view.data_type())
            {
                return Ok(true);
            }
        }
    }
    let mut value = row
        .lookup(&Term::<Any>::var(ConceptDescriptor::VALUE))?
        .content()?;
    if !read_as(kind, &mut value) {
        return Ok(false);
    }
    if !stored {
        row.rebind(ConceptDescriptor::VALUE, value);
    }
    Ok(true)
}

/// Whether a bind took. A value the term's type does not read, and one
/// that disagrees with what the term is already bound to, make the row
/// one the caller's terms do not match: it is passed over, as a scan
/// into the same term passes over it. Any other failure is an error.
fn took(bound: Result<(), EvaluationError>) -> Result<bool, EvaluationError> {
    match bound {
        Ok(()) => Ok(true),
        Err(EvaluationError::KindMismatch { .. } | EvaluationError::Assignment { .. }) => Ok(false),
        Err(error) => Err(error),
    }
}

/// Plan-time narrowing for a [`ConceptQuery`] step: undeclared fields whose
/// caller-narrowed variable carries a narrower type, fields of any type whose
/// caller variable is of a listing of entities, and declared fields whose
/// caller variable carries a kind that can round or truncate a numeric value
/// read through the field's declared lens. Computed once when the plan step is
/// built so evaluation pays only a pointer check in the common (`None`) case.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConceptNarrowing {
    /// Undeclared fields narrowed by the surrounding rule's `TypeEnv`, and
    /// fields read as one of the entities listed, keyed
    /// by the canonical field name (`ConceptDescriptor::VALUE` for an
    /// attribute concept).
    pub(crate) fields: Vec<(String, Kind)>,
    /// Parameter names (as keyed in `ConceptQuery::terms`) of declared fields
    /// whose caller variable carries a kind that can round or truncate a
    /// numeric value read through the field's declared lens, so
    /// `merge_parameters` must check `Value::same_number` on those fields.
    pub(crate) exact_fields: Vec<String>,
    /// Whether the read of an attribute concept binds a number as it is
    /// stored or concluded, for a reader that reads it through the type the
    /// field declares itself: a concept's own rule, whose row a number
    /// written out is met by ([`ConceptQuery::holding_stored`]). The type decides
    /// which rows are read and elected among either way.
    pub(crate) stored: bool,
}

impl ConceptNarrowing {
    /// Whether `narrowing` reads numbers [as stored](Self::stored).
    fn reads_stored(narrowing: Option<&Self>) -> bool {
        narrowing.is_some_and(|narrowing| narrowing.stored)
    }
}

fn is_whole_number(vt: Type) -> bool {
    matches!(
        vt,
        Type::UnsignedInt
            | Type::SignedInt
            | Type::U8
            | Type::U16
            | Type::U32
            | Type::U64
            | Type::U128
            | Type::I8
            | Type::I16
            | Type::I32
            | Type::I64
            | Type::I128
    )
}

/// Whether reading a value already lensed through `declared` into a caller
/// variable of kind `stripped` (interval removed) can change its numeric
/// value (flooring a fraction or rounding an integer/float).
fn can_round_declared(declared: Type, stripped: &Kind) -> bool {
    if !declared.is_number() {
        return false;
    }
    let base = Kind::from(declared);
    if *stripped == base || (stripped.is_optional() && stripped.clone().required() == base) {
        return false;
    }
    if is_whole_number(declared)
        && !stripped.primitive_part().contains(Type::Float)
        && !stripped
            .refinement()
            .is_some_and(|r| r.views.iter().any(|v| !is_whole_number(v)))
    {
        return false;
    }
    true
}

#[inline]
fn narrow_disjunction(plan: Disjunction, narrowing: Option<&ConceptNarrowing>) -> Disjunction {
    match narrowing {
        Some(narrowing) if !narrowing.fields.is_empty() => plan.narrowed(&narrowing.fields),
        _ => plan,
    }
}

#[inline]
fn narrow_arc_disjunction(
    plan: Arc<Disjunction>,
    narrowing: Option<&ConceptNarrowing>,
) -> Arc<Disjunction> {
    match narrowing {
        Some(narrowing) if !narrowing.fields.is_empty() => {
            Arc::new(plan.narrowed(&narrowing.fields))
        }
        _ => plan,
    }
}

/// Merge a Match with parameter names back into a Match with user
/// variable names after evaluation. Both Present and Absent
/// bindings are propagated. `None` when the caller's terms do not
/// match the result (see [`took`]).
///
/// For each parameter in `exact`, a numeric value already read through a
/// declared field's own lens must equal what the caller variable's narrowed
/// kind reads it as (`Value::same_number`): e.g. `0.5` read from a `float:32`
/// field does not silently floor to `0` when bound into a variable narrowed by
/// a `natural:` join, whereas `3.0` (`3`) and `-0.0` (`0`) pass.
fn merge_parameters(
    base: &Match,
    result: &Match,
    terms: &Parameters,
    exact: &[String],
) -> Result<Option<Match>, EvaluationError> {
    let mut merged = base.clone();

    for (param_name, user_param) in terms.iter() {
        if matches!(user_param, Term::Constant(_)) {
            continue;
        }
        if exact.iter().any(|name| name == param_name)
            && let Some(kind) = user_param.kind()
            && let Some(value) = result.value_of(param_name)
            && value.data_type().is_number()
        {
            match kind.view(value.clone()) {
                Some(viewed) if viewed.same_number(value) => {}
                _ => return Ok(None),
            }
        }

        // The slot moves over as it is: a binding a scan made in place
        // stays in place in the caller's row.
        match merged.bind_slot_of(user_param, result, param_name) {
            // Unbound is expected: not every parameter survives the
            // concept evaluation (e.g. a blank slot the rule never
            // touched). Skip and let the user variable stay
            // un-extended.
            Ok(None) | Ok(Some(false)) => {}
            Ok(Some(true)) => {
                if let Some(name) = user_param.shared_name()
                    && let Some(standing) = result.standing_of(param_name)
                {
                    merged.cite_variable_standing(name, standing);
                }
            }
            Err(error) => {
                if !took(Err(error))? {
                    return Ok(None);
                }
            }
        }
    }
    merged.adopt_citations(result);

    Ok(Some(merged))
}

/// Represents an application of a concept with specific term bindings.
/// This is used when querying for entities that match a concept pattern.
///
/// Serializes as the formal notation:
/// `{ "assert": <ConceptDescriptor>, "where": <Parameters> }`.
///
/// A keyed-collection field is bound as an **entry**: under the field,
/// `{"the": <key term>, "is": <value term>}` — a mini fact, in the
/// slots an attribute query already uses. Internally the pair is two
/// operands, the field and its key operand
/// ([`The::key_operand`]), and the two forms convert on the
/// wire: the entry is what a document holds, the operands are what
/// the rule binds.
#[derive(Debug, Clone, PartialEq)]
pub struct ConceptQuery {
    /// The concept predicate being applied.
    pub predicate: ConceptDescriptor,
    /// The term bindings for this concept application.
    pub terms: Parameters,
}

/// One binding of a `where` map on the wire: a term, or a
/// collection entry.
#[derive(Serialize, Deserialize)]
#[serde(untagged)]
enum Bound {
    Entry {
        #[serde(default = "blank", skip_serializing_if = "is_blank")]
        the: Pattern,
        #[serde(default = "blank", skip_serializing_if = "is_blank")]
        is: Pattern,
    },
    Term(Pattern),
}

fn blank() -> Pattern {
    Pattern::Term(Term::blank())
}

fn is_blank(pattern: &Pattern) -> bool {
    matches!(pattern, Pattern::Term(term) if term.says_nothing())
}

#[derive(Serialize)]
struct ConceptQueryOut<'a> {
    assert: &'a ConceptDescriptor,
    #[serde(rename = "where")]
    terms: BTreeMap<&'a str, Bound>,
}

#[derive(Deserialize)]
struct ConceptQueryIn {
    assert: ConceptDescriptor,
    #[serde(rename = "where")]
    terms: BTreeMap<String, Buffered>,
}

impl Serialize for ConceptQuery {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut terms: BTreeMap<&str, Bound> = BTreeMap::new();
        let mut keys: BTreeMap<String, &str> = BTreeMap::new();
        for (name, _) in self.predicate.collections() {
            keys.insert(The::key_operand(name), name);
        }
        // What a name holds as it is written: the pattern where it holds
        // a map or a list of terms, and its term otherwise. A premise
        // reads the whole value's variable there, which is never written.
        let held = |name: &str| -> Option<Pattern> { self.terms.pattern(name) };
        for (name, _) in self.terms.iter() {
            let Some(written) = held(name) else {
                continue;
            };
            if let Some(field) = keys.get(name) {
                // The key half of an entry: folded under its field.
                let is = held(field).unwrap_or_else(blank);
                terms.insert(field, Bound::Entry { the: written, is });
            } else if self.predicate.collections().any(|(field, _)| field == name) {
                terms.entry(name).or_insert_with(|| Bound::Entry {
                    the: blank(),
                    is: written,
                });
            } else {
                terms.insert(name, Bound::Term(written));
            }
        }
        ConceptQueryOut {
            assert: &self.predicate,
            terms,
        }
        .serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for ConceptQuery {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        use serde::de::Error as _;
        let raw = ConceptQueryIn::deserialize(deserializer)?;
        let mut terms = Parameters::new();
        for (name, Buffered(value)) in raw.terms {
            // A binding of a name its concept does not have (not its entity,
            // a field, a field's key or a layer a field reads): a body an
            // earlier release wrote may hold one, which reads nothing and is
            // read as absent (see `body::reading_earlier`); in a body in a
            // format this release writes it is a key it does not know. An
            // author's premise is refused for one as it compiles.
            if !raw.assert.binds(&name) {
                if body::reading_earlier() {
                    continue;
                }
                body::unknown(|| format!("where.{name}"));
            }
            let collection = raw.assert.collections().any(|(field, _)| field == name);
            // An entry object carries `the`/`is` and no `?`, and is
            // empty when both are blank, which are left out; anything
            // else under a collection field is a bare value term,
            // which binds every entry (`{_: ?value}`).
            let entry = collection
                && value.as_object().is_some_and(|map| {
                    map.is_empty()
                        || (!map.contains_key("?")
                            && (map.contains_key("the") || map.contains_key("is")))
                });
            let bound: Bound = if entry {
                body::from_value(value).map_err(D::Error::custom)?
            } else {
                Bound::Term(body::from_value(value).map_err(D::Error::custom)?)
            };
            match bound {
                Bound::Entry { the, is } => {
                    terms.set(The::key_operand(&name), the);
                    terms.set(name, is);
                }
                Bound::Term(pattern) => {
                    terms.set(name, pattern);
                }
            }
        }
        Ok(ConceptQuery {
            predicate: raw.assert,
            terms,
        })
    }
}

impl ConceptQuery {
    /// This application with each constant conformed to the type its
    /// field declares (see [`Value::conform`]), and a constant `this` to
    /// an entity. A constant written bare reads as the first type its
    /// payload fits, so it may name the field's value under another type,
    /// which no claim of the field would match.
    pub fn conformed(mut self) -> Self {
        let mut conformed = Vec::new();
        for (name, term) in self.terms.iter() {
            let Term::Constant(value) = term else {
                continue;
            };
            let kind = if name == "this" {
                Some(Type::Entity)
            } else {
                self.predicate
                    .with()
                    .iter()
                    .find(|(field, _)| field == name)
                    .and_then(|(_, field)| field.content_type())
            };
            if let Some(kind) = kind {
                let fitted = value.clone().conform(kind);
                if &fitted != value || matches!(kind, Type::DecimalPlaces(_)) {
                    conformed.push((name.clone(), fitted));
                }
            }
        }
        for (name, value) in conformed {
            self.terms.insert(name, Term::Constant(value));
        }
        self
    }

    /// Estimate the cost of this concept application given the current environment.
    /// A concept is essentially a join over N fact lookups (one per attribute).
    /// Each fact lookup has the form: (this, attribute_i, value_i).
    ///
    /// Cost model:
    /// - If "this" is bound: Sum of costs for each attribute lookup
    ///   - For both 2/3 and 3/3 constraint:
    ///     - Cardinality::One: LOOKUP_COST
    ///     - Cardinality::Many: RANGE_READ_COST
    ///
    /// - If "this" is unbound but any attribute value is bound:
    ///   - Prefer Cardinality::One attribute (nearly free - just returns `this`)
    ///   - Otherwise use Cardinality::Many (expensive - scan + lookups for each result)
    ///
    /// - If nothing is bound: Returns None (should be blocked)
    pub fn estimate(&self, env: &Environment) -> Option<usize> {
        // Check if "this" parameter is bound
        let this_bound = if let Some(this) = self.terms.get("this") {
            this.is_bound(env)
        } else {
            false
        };

        if this_bound {
            // Entity is known - each attribute is a lookup (the + of known)
            let mut total = CONCEPT_OVERHEAD; // Add overhead for potential rule evaluation
            for (name, attribute) in self.predicate.with().iter() {
                // Check if this attribute's value is also bound
                total += attribute.estimate(
                    true,
                    if let Some(param) = self.terms.get(name) {
                        param.is_bound(env)
                    } else {
                        false
                    },
                );
            }
            Some(total)
        } else {
            // Entity is not bound - categorize attributes to find best execution strategy
            let mut bound_one: Option<&ConceptFieldDescriptor> = None;
            let mut bound_many: Option<&ConceptFieldDescriptor> = None;
            let mut unbound_one: Option<&ConceptFieldDescriptor> = None;
            let mut unbound_many: Option<&ConceptFieldDescriptor> = None;

            for (name, attribute) in self.predicate.with().iter() {
                if let Some(param) = self.terms.get(name) {
                    if param.is_bound(env) {
                        match attribute.cardinality() {
                            Cardinality::One => {
                                bound_one = Some(attribute);
                                break; // Best case found, stop searching
                            }
                            Cardinality::Many if bound_many.is_none() => {
                                bound_many = Some(attribute);
                            }
                            _ => {}
                        }
                    } else {
                        // Term exists but not bound
                        match attribute.cardinality() {
                            Cardinality::One if unbound_one.is_none() => {
                                unbound_one = Some(attribute);
                            }
                            Cardinality::Many if unbound_many.is_none() => {
                                unbound_many = Some(attribute);
                            }
                            _ => {}
                        }
                    }
                } else {
                    // No term at all
                    match attribute.cardinality() {
                        Cardinality::One if unbound_one.is_none() => {
                            unbound_one = Some(attribute);
                        }
                        Cardinality::Many if unbound_many.is_none() => {
                            unbound_many = Some(attribute);
                        }
                        _ => {}
                    }
                }
            }

            // Determine initial scan strategy based on what we found
            // For lead attribute: of=false (finding entity), is=bound (value bound or not)
            let (lead, bound) = if let Some(attribute) = bound_one {
                // Best case: bound Cardinality::One - lookup returns `this` directly
                (attribute, true)
            } else if let Some(attribute) = bound_many {
                // Bound Cardinality::Many - scan with value constraint
                (attribute, true)
            } else if let Some(attribute) = unbound_one {
                // No bound attributes but have Cardinality::One - cheaper scan
                (attribute, false)
            } else if let Some(attribute) = unbound_many {
                // Worst case: use unbound Cardinality::Many
                (attribute, false)
            } else {
                unreachable!("concept without attributes is not possible")
            };

            // Start with initial cost including overhead for potential rule evaluation
            // of=false (finding entity), is=bound
            let mut total = CONCEPT_OVERHEAD + lead.estimate(false, bound);

            for (name, attribute) in self.predicate.with().iter() {
                if lead != attribute {
                    total += attribute.estimate(
                        true,
                        if let Some(param) = self.terms.get(name) {
                            param.is_bound(env)
                        } else {
                            false
                        },
                    );
                }
            }

            Some(total)
        }
    }

    /// Returns the parameters for this concept application
    pub fn parameters(&self) -> Parameters {
        self.terms.clone()
    }

    /// Returns the schema describing this concept's attributes and their types.
    pub fn schema(&self) -> Schema {
        let mut schema = self.predicate.schema();
        // A set-widened read of an attribute concept binds its value
        // `Absent` where nothing matched, so the slot admits `Nothing`
        // for inference and planning alike. A field that declares no
        // type admits any value, and `Nothing` with it: left untyped, the
        // slot would be inferred to demand a value, and the entity with
        // none dropped.
        if let Some((name, _)) = self.predicate.attribute_field()
            && self.widens()
        {
            if let Some(field) = schema.get_mut(name) {
                field.content_type = Some(match field.content_type.take() {
                    Some(kind) => kind.optional(),
                    None => Kind::from(Primitive::ANY),
                });
                field.requirement = Requirement::Optional;
            }
            // A left join is per entity: the entity must come from a
            // premise before it, as an optional scan's does.
            if let Some(this) = schema.get_mut("this") {
                this.requirement = Requirement::Required(None);
            }
        }
        // No field declares a listing of entities, so the variable of a
        // premise written with one is typed by its term: left out, the
        // rule's inference would type it by the field and lose the cases.
        for (name, kind) in self.listed() {
            if let Some(field) = schema.get_mut(name) {
                field.content_type = Some(match field.content_type.take() {
                    Some(declared) if declared.is_optional() => {
                        let kind = kind.clone().optional();
                        declared.intersect(&kind).unwrap_or(kind)
                    }
                    Some(declared) => declared.intersect(kind).unwrap_or_else(|| kind.clone()),
                    None => kind.clone(),
                });
            }
        }
        schema
    }

    /// Whether a term of this read is typed by a listing of entities.
    pub(crate) fn lists(&self) -> bool {
        self.listed().next().is_some()
    }

    /// Whether a term of this read is a variable whose name `asked` holds of.
    pub(crate) fn reads_any(&self, asked: impl Fn(&str) -> bool) -> bool {
        self.terms
            .iter()
            .any(|(_, term)| term.name().is_some_and(&asked))
    }

    /// Each parameter whose variable is typed by a listing of entities
    /// ([`Kind::lists`]), with its type.
    fn listed(&self) -> impl Iterator<Item = (&str, &Kind)> {
        self.terms.iter().filter_map(|(name, term)| match term {
            Term::Variable {
                descriptor: Any(Some(kind)),
                ..
            } if kind.lists() => Some((name.as_str(), kind)),
            _ => None,
        })
    }

    /// What this read polls its rows under ([`Identity`]): its concept,
    /// and the key it reads a keyed collection's entry at, where its terms
    /// hold one.
    fn identity(&self) -> Identity {
        let key = match self.terms.get(entry_key()) {
            Some(Term::Constant(key)) => Some(key),
            _ => None,
        };
        Identity::of(self.predicate.identity_cell(), key)
    }

    /// Evaluates this concept application within the given context, producing
    /// a selection stream.
    ///
    /// Rather than threading a scope through the entire evaluation pipeline,
    /// we derive the binding pattern (adornment) from the first match and
    /// use it to obtain a specialized, cached execution plan. This is the
    /// key insight from magic set optimization applied locally: the adornment
    /// is computed at the point of use from what's actually bound, rather
    /// than carried globally through every evaluation step.
    ///
    /// Every incoming row goes through one evaluation of that plan: each is
    /// renamed into the concept's parameters and placed in a scope nested in
    /// it ([`Match::within`]), and each result is merged back into the row it
    /// came from. Evaluating the plan once per row instead rebuilt the whole
    /// pipeline, every step's stream and a copy of the plan, for every row.
    ///
    /// Each constant is first conformed to the type its field declares
    /// ([`conformed`](Self::conformed)): `+41` under a natural field reads
    /// the natural `41`, which is the value a claim of the field holds.
    ///
    /// The one implementation of [`Application::evaluate`] for a concept
    /// query, reached through the trait alone, so every caller (a plan's
    /// concept premise, an embedder's `select`) evaluates the same way.
    ///
    /// [`Application::evaluate`]: crate::query::Application::evaluate
    pub(crate) fn evaluate_application<'a, Env, M: Selection + 'a>(
        self,
        selection: M,
        env: &'a Env,
    ) -> impl Selection + 'a
    where
        Env: crate::Scope<'a>,
    {
        // The caller's stream is erased at every entry (here, in
        // `evaluate_unsorted`, `through` and the conjunction's merge), and
        // the body lives in a function generic over the environment
        // alone. A rule body evaluates its premises through these entries
        // again, and a closure or async block inside a generic function
        // carries that function's arguments in its own type: a body
        // generic over the stream handed the next level a type that held
        // this level's, and the compiler unrolled the recursion forty
        // levels deep (a 50 KB type term) in a workload's binary.
        //
        // No relation declares a listing of entities, so a term of one
        // narrows this read here, as a rule's plan narrows its premises.
        let narrowing = match self.lists() {
            true => self.narrowing(),
            false => None,
        };
        self.evaluate_proved(selection, env, None, narrowing, Descent::default())
    }

    /// [`evaluate_application`](Self::evaluate_application), as a step of a
    /// rule whose comparisons give the read `ranges`: the variables its
    /// comparisons with a constant filter, and its comparisons of two
    /// variables. See [`bounds`](Self::bounds) and
    /// [`relative_bounds`](Self::relative_bounds). The read is polled on
    /// `descent`, the descent of the read whose body it is a premise of, or
    /// none where it is read by itself (see [`nesting`]).
    pub(crate) fn evaluate_proved<'a, Env, M: Selection + 'a>(
        self,
        selection: M,
        env: &'a Env,
        ranges: Option<Arc<Ranges>>,
        narrowing: Option<Arc<ConceptNarrowing>>,
        descent: Descent<'a>,
    ) -> impl Selection + 'a
    where
        Env: crate::Scope<'a>,
    {
        if !self.terms.has_shapes() {
            return self.conformed().evaluate_erased(
                Box::pin(selection),
                env,
                false,
                ranges,
                narrowing,
                descent,
            );
        }
        // A parameter that is a map or a list of terms: the concept is
        // read with a variable standing for the whole value in its place.
        // Where the pattern's variables are bound the whole is built
        // first and the concept is read by it. What the concept binds the
        // whole to is then taken apart by the pattern, and a row that
        // does not match is dropped. A rule's body has this done by its
        // plan (see `pattern::lower`); a query run by itself, and a
        // negated premise, come here.
        //
        // Both ways leave by the one stream `evaluate_erased` makes, and
        // that stream holds nothing for the patterns: it reads them from
        // the terms it is given. A stream wrapped around it, or a box
        // around it to give the two ways one type, would be more for
        // every query of terms alone to be moved and polled through.
        let (terms, shapes) = self.terms.told_apart();
        let built: Pin<Box<dyn Selection + 'a>> =
            Box::pin(pattern::build(shapes.into(), selection));
        ConceptQuery {
            predicate: self.predicate,
            terms,
        }
        .conformed()
        .evaluate_erased(built, env, true, ranges, narrowing, descent)
    }

    /// Evaluates the application. Where its terms hold a map or a list,
    /// which `apart` says, the concept is read with the whole of each in
    /// its slot, and each row it yields has what the concept bound each
    /// whole to taken apart by its pattern; a row that does not match is
    /// dropped (see [`pattern::take_apart`]).
    fn evaluate_erased<'a, Env>(
        self,
        selection: Pin<Box<dyn Selection + 'a>>,
        env: &'a Env,
        apart: bool,
        ranges: Option<Arc<Ranges>>,
        narrowing: Option<Arc<ConceptNarrowing>>,
        descent: Descent<'a>,
    ) -> impl Selection + 'a
    where
        Env: crate::Scope<'a>,
    {
        // The read of a concept of one field that picks is its own boxed
        // stream, entered through a pointer: held inline, its state would
        // be part of every concept read's, picking or not.
        let picking = self.predicate.picked_relation().is_some();
        let asked = picking.then(|| self.clone());
        let app = self.canonical();
        let this = app.terms.get("this").cloned();
        // The application is given whole to its evaluation where its
        // terms are terms alone, as it was before a parameter could hold
        // a pattern, and is kept where they hold one, to take each row
        // apart by. It is held as an option for that, which is no larger
        // than the application: the stream of a read of terms alone
        // holds what it held, and nothing for the patterns.
        let mut app = Some(app);

        // What this read derives, the rows its rules' bodies yield, is
        // polled as a read nested in the reads polling it
        // (`nesting::Nested`), so reads inside any number of others poll
        // with a bounded stack. Those rows are boxed as they were, and
        // the box is what a read hands to its driver. What comes before
        // is polled here: the first row of the input, which is not
        // derived inside this read, and the ask for its rules.
        try_stream! {
            // A read that closes a cycle of rules fails before it reads
            // anything, its input included.
            descent.acyclic()?;
            let mut descent = descent;
            let mut selection = selection;
            if let Some(asked) = asked {
                // The pick's rows are this read's: they are polled on
                // its descent, and the input as its input.
                descent = descent.root();
                let input = Input::within(descent.clone(), selection);
                match Box::pin(asked.picked(input, env, descent.clone())).await? {
                    Picked::Answered(mut rows) => {
                        while let Some(mut row) = rows.next().await {
                            if apart && let Some(query) = &app {
                                row = match pattern::take_apart(&query.terms, row) {
                                    Some(row) => row,
                                    None => continue,
                                };
                            }
                            yield row?;
                        }
                        return;
                    }
                    Picked::Declined(rows) => selection = rows.into_rows(),
                }
            }
            let Some(first) = selection.next().await else {
                return;
            };
            let first = first?;

            let Some(query) = app.as_ref() else {
                return;
            };
            let rules = Provider::<SelectRules>::execute(env, query.predicate.clone()).await?;
            let Some(query) = app.as_ref() else {
                return;
            };
            // An attribute concept read with its entity free is a merge
            // input (see `Conjunction::merge_variable`): its rows leave
            // sorted on the entity, as a scan's would. Derived rows arrive
            // in their rules' order, so the read is buffered and sorted
            // whenever something derives the attribute.
            let sort = query.predicate.attribute_field().is_some()
                && !rules.installed().is_empty()
                && this
                    .as_ref()
                    .is_some_and(|term| term.name().is_some() && !first.contains(term));
            let reading = if apart {
                query.clone()
            } else {
                let Some(query) = app.take() else {
                    return;
                };
                query
            };
            // The inner evaluation is boxed. Held inline, its state would
            // be part of this stream's state, which every caller moves when
            // it returns and again when it boxes it: the inner state's size
            // copied per evaluation of a concept, before any row is read.
            // That box is the read nested in the reads polling this one:
            // the rest of the input is polled inside it, as its input,
            // and the reads its rules' bodies make are handed its descent.
            //
            // A read made by itself of a concept no rule derives (a read
            // of stored claims, the commonest) is alone: nothing is
            // derived inside it, and a read its rows make that some rule
            // derives roots a descent of its own, so it starts none.
            let alone = !descent.rooted()
                && rules.installed().is_empty()
                && rules.recursion().is_none()
                && rules.reducing().next().is_none()
                && rules.exact().is_none();
            let (identity, descent, input): (_, _, Pin<Box<dyn Selection + 'a>>) = if alone {
                (
                    None,
                    descent,
                    Box::pin(stream::iter([Ok(first)]).chain(selection)),
                )
            } else {
                let identity = reading.identity();
                let descent = descent.root();
                let input = Input::within(
                    descent.clone(),
                    stream::iter([Ok(first)]).chain(selection),
                );
                (Some(identity), descent, Box::pin(input))
            };
            let rows = Box::pin(reading.evaluate_unsorted(
                rules,
                input,
                env,
                ranges,
                narrowing,
                descent.clone(),
            ));
            let mut unsorted = match identity {
                None => Rows::Alone(rows),
                Some(identity) => Rows::Nested(Nested::within(descent, identity, rows).admitted()),
            };
            if sort {
                let mut rows: Vec<(Vec<u8>, Match)> = Vec::new();
                let key = |row: &Match| {
                    this.as_ref()
                        .and_then(|term| row.value_of(term.name()?))
                        .map(dialog_corpus::encode_value_owned)
                        .unwrap_or_default()
                };
                // A read of terms alone takes each row as it arrives, as
                // it did before a parameter could hold a pattern; a read
                // with patterns takes each apart first.
                if app.is_none() {
                    while let Some(row) = unsorted.next().await {
                        let row = row?;
                        rows.push((key(&row), row));
                    }
                } else {
                    while let Some(row) = unsorted.next().await {
                        let taken = app
                            .as_ref()
                            .and_then(|query| pattern::take_apart(&query.terms, row));
                        let Some(row) = taken else {
                            continue;
                        };
                        let row = row?;
                        rows.push((key(&row), row));
                    }
                }
                rows.sort_by(|a, b| a.0.cmp(&b.0));
                for (_, row) in rows {
                    yield row;
                }
                return;
            }
            // A read of terms alone yields each row as it arrives, as it
            // did before a parameter could hold a pattern: one loop with a
            // take-apart in it moved every row through the place it could
            // be replaced in. A read with patterns has its own loop, which
            // takes each row apart in the place it arrived in, borrowing
            // the application afresh for each row. Neither holds a second
            // value across its yield, nor a borrow of the application, so
            // the stream holds no more than it did; the second loop is a
            // second place to resume at, not more to keep.
            if app.is_none() {
                while let Some(row) = unsorted.next().await {
                    yield row?;
                }
            } else {
                while let Some(row) = unsorted.next().await {
                    let taken = app
                        .as_ref()
                        .and_then(|query| pattern::take_apart(&query.terms, row));
                    let Some(row) = taken else {
                        continue;
                    };
                    yield row?;
                }
            }
        }
    }

    /// [`evaluate`](Self::evaluate) with the rules already resolved,
    /// yielding rows in evaluation order. The reads its rules' bodies
    /// make are polled on `descent`, this read's.
    fn evaluate_unsorted<'a, Env>(
        self,
        rules: ConceptRules,
        selection: Pin<Box<dyn Selection + 'a>>,
        env: &'a Env,
        ranges: Option<Arc<Ranges>>,
        narrowing: Option<Arc<ConceptNarrowing>>,
        descent: Descent<'a>,
    ) -> impl Selection + 'a
    where
        Env: crate::Scope<'a>,
    {
        let app = self;
        // An entry of a collection others of which are on a cycle evaluates
        // as any relation, by the rules of the type it is read under. Taken
        // here, so that the stream holds the rules once.
        let rules = app.off_every_cycle(rules);

        try_stream! {
            let mut selection = selection;
            let Some(first) = selection.next().await else {
                return;
            };
            let first = first?;

            // A concept on a dependency cycle cannot evaluate top-down (it
            // would recurse unboundedly): its component's semi-naive fixpoint
            // is computed once and the caller's bindings join against the
            // rows.
            let widen = app.widens();
            if rules.recursion().is_some() {
                // The component yields its candidates as a set; a read
                // under cardinality one elects one of them at the exit,
                // so a reader outside the component sees one value. Each
                // row stands as the newest fact any of its derivations
                // consumed, ranked past the values of its cell it
                // displaced, so it competes as it would had its relation
                // not been recursive.
                //
                // Boxed, as the relation below is. The caller boxes this
                // stream, and a stream has room for the largest thing each
                // of its stops waits on, one beside the other, so without
                // these boxes that allocation would carry the fixpoint's two
                // futures and the relation's stream, which a plain read
                // never runs.
                let table = Box::pin(app.cycles(&rules, env, &descent)).await?;
                let mut table = Box::pin(app.elect_component(&rules, table, env, &descent)).await?;
                match ConceptNarrowing::reads_stored(narrowing.as_deref()) {
                    true => fixpoint::hold(&mut table),
                    false => fixpoint::mark_repeats(&mut table),
                }
                let repeats = table.iter().any(|answer| answer.repeats);
                let rows = stream::iter([Ok(first)]).chain(selection);
                for await each in rows {
                    let input = each?;
                    let mut matched = false;
                    // A number written out is met by what each row was read
                    // from, any other by what the row reads as.
                    let written = fixpoint::written_in(&input, &app.terms);
                    // Two rows that read as one may both meet it, where a
                    // type reads by places: they are one answer.
                    let mut answered = (repeats && !written.is_empty()).then(HashSet::new);
                    for answer in table.iter() {
                        if let Some(merged) = fixpoint::met(answer, &input, &app.terms, &written)? {
                            if let Some(answered) = &mut answered
                                && !answered.insert(fixpoint::row_key(&answer.row))
                            {
                                continue;
                            }
                            matched = true;
                            yield merged;
                        }
                    }
                    if widen && !matched {
                        let row = widened(&input, &app.terms)?;
                        if let Some(row) = row {
                            yield row;
                        }
                    }
                }
                return;
            }

            // A reducing rule's fold reads every row of a group, so a
            // caller's bindings must never restrict the rows within one:
            // each reducing rule's folded rows are computed once and the
            // caller's bindings join against the output (the fixpoint-table
            // shape). A constant the query names for a grouping field
            // restricts which groups are folded, never a group's rows, so
            // it seeds the body. The plain rules plan as usual.
            let mut reduced: Vec<Folded> = Vec::new();
            for rule in rules.reducing() {
                // The concept's own rule copies the facts its fields pick:
                // a pick ties by the numbers held, and a number written out
                // is met by them.
                let own = ptr::eq(rule, rules.implicit());
                let rows = reduce_rows(rule, &app.terms, env, &descent, own).await?;
                reduced.extend(Folded::by(rule, rows));
            }
            // All matches in the selection share the first one's binding
            // pattern (same variables bound), only the values differ.
            // One rule derives the attribute of this attribute concept:
            // while nothing is stored under it, the rule re-headed onto
            // the concept is its whole answer, its rows elected per
            // entity as the relation's would be. A concept of several
            // attributes selects each attribute and joins them, which a
            // body yielding several rows for one entity does not; it is
            // answered this way only when its rule's body yields at most
            // one row per entity, which is then each attribute's one
            // candidate and so what every election picks.
            if let Some(exact) = rules.exact()
                && app.layer_free()
                && (app.predicate.attribute_field().is_some() || exact.rule.single_valued())
                && stored_absent(&exact.attributes, env).await?
                && let Some(plan) =
                    rules.plan_exact(&app.seeds(app.election(&rules).is_some()), &first)
            {
                #[cfg(test)]
                evaluations::note();
                let elect = app.election(&rules);
                let declared = declared(&app.predicate);
                let stored = ConceptNarrowing::reads_stored(narrowing.as_deref());
                let plan = narrow_disjunction(plan, narrowing.as_deref());
                let exact = narrowing.filter(|n| !n.exact_fields.is_empty());
                let rows = stream::iter([Ok(first)]).chain(selection);
                for await merged in app.through(&plan, rows, env, Reading { elect, widen, declared, stored, exact }, descent) {
                    yield merged?;
                }
                return;
            }

            // An attribute concept some rule derives: candidates from the
            // stored scan, every head and every fold are elected per
            // entity and one row is built per winner.
            if app.predicate.attribute_field().is_some() && !rules.installed().is_empty() {
                let rows = stream::iter([Ok(first)]).chain(selection);
                for await row in Box::pin(app.relation(rules, reduced, None, rows, env, narrowing, None, descent)) {
                    yield row?;
                }
                return;
            }

            let elect = app.election(&rules);
            let seeds = app.seeds(elect.is_some());
            // A key range from the values each incoming row binds: a
            // window's read of its list, read row by row
            // ([`read_each_row`](Self::read_each_row)). Its stream is a box of
            // its own, read by the loop that reads a plan's rows: a loop of
            // its own here would add room for its row to this stream's state,
            // which every read holds, ranged or not.
            let each_row = elect.is_none()
                && !widen
                && reduced.is_empty()
                && Ranges::relative(ranges.as_deref())
                    .is_some_and(|ranged| app.relative_bounds(&first, ranged, &mut Vec::new()));

            if reduced.is_empty() {
                let read = if each_row {
                    let rows = Box::pin(stream::iter([Ok(first)]).chain(selection));
                    app.read_each_row(rules, rows, env, ranges, narrowing, descent)
                } else {
                    let plan = app.ranged_plan(
                        &rules,
                        &seeds,
                        &first,
                        &app.proved_bounds(&first, ranges.as_deref(), elect.is_none() && !widen),
                        narrowing.as_deref(),
                    );
                    let exact = narrowing.filter(|n| !n.exact_fields.is_empty());
                    let rows = stream::iter([Ok(first)]).chain(selection);
                    app.through(&plan, rows, env, Reading { elect, widen, declared: None, stored: false, exact }, descent)
                };
                for await merged in read {
                    yield merged?;
                }
                return;
            }
            let plan = app.ranged_plan(
                &rules,
                &seeds,
                &first,
                &app.proved_bounds(&first, ranges.as_deref(), elect.is_none() && !widen),
                narrowing.as_deref(),
            );
            let exact = narrowing.filter(|n| !n.exact_fields.is_empty());
            let rows = stream::iter([Ok(first)]).chain(selection);

            let answers: Vec<fixpoint::Answer> =
                reduced.into_iter().map(|folded| folded.answer).collect();

            if widen {
                // Folded rows and scanned rows both count as matches for
                // the widening, so each input is evaluated on its own:
                // the one shape where the pipeline is per row.
                for await each in rows {
                    let input = each?;
                    let mut matched = false;
                    for merged in fixpoint::meeting(&answers, &input, &app.terms)? {
                        matched = true;
                        yield merged;
                    }
                    let copy = input.clone();
                    let single = stream::once(async move { Ok(copy) });
                    for await merged in app.through(&plan, single, env, Reading { elect: elect.clone(), widen: false, declared: None, stored: false, exact: exact.clone() }, descent.clone()) {
                        matched = true;
                        yield merged?;
                    }
                    if !matched {
                        let row = widened(&input, &app.terms)?;
                        if let Some(row) = row {
                            yield row;
                        }
                    }
                }
            } else {
                let (joining, planned) = fork_stream(rows);
                let terms = app.terms.clone();
                let joined = joining
                    .and_then(move |input| {
                        let rows = fixpoint::meeting(&answers, &input, &terms);
                        future::ready(rows.map(|rows| stream::iter(rows.into_iter().map(Ok))))
                    })
                    .try_flatten();
                let planned = app.through(&plan, planned, env, Reading { elect, widen, declared: None, stored: false, exact }, descent);
                for await merged in stream_select!(Box::pin(joined), planned) {
                    yield merged?;
                }
            }
        }
    }

    /// `table`, the rows a recursive component yields for this read, as the
    /// types it declares read them ([`fixpoint::read_out`]): an attribute's
    /// elected per cell under cardinality one.
    ///
    /// An entry whose `rules` say how it elects is read by no rule on its
    /// own cycle, which the analysis sees to. So it is read here as a
    /// relation off the cycle is ([`relation`](Self::relation)), from its
    /// stored facts and its rules over the component's rows: a row of the
    /// component names no rule, and could not say whose candidate it is.
    async fn elect_component<'a, Env>(
        &self,
        rules: &ConceptRules,
        mut table: Vec<fixpoint::Answer>,
        env: &'a Env,
        descent: &Descent<'a>,
    ) -> Result<Vec<fixpoint::Answer>, EvaluationError>
    where
        Env: crate::Scope<'a>,
    {
        let Some((name, field)) = self.predicate.attribute_field() else {
            return Ok(table);
        };
        let election = Election::of(field);
        let declared = field.content_type().map(Kind::from);
        let lens = lens(&self.terms);
        let electing: BTreeSet<String> = match election.elects() {
            true => Electors::of(rules, [&declared, &lens])
                .named
                .into_iter()
                .flat_map(|(_, entries)| entries.at)
                .collect(),
            false => BTreeSet::new(),
        };
        let key_operand = The::key_operand(name);
        if !electing.is_empty() {
            table.retain(|answer| {
                !matches!(
                    answer.row.get(&key_operand),
                    Some(Value::String(key)) if electing.contains(key)
                )
            });
        }
        if election.elects() {
            table = election.elect_component(table, name)?;
        }
        // What no cycle yields of a collection read whole.
        if let Some(rest) = self.beside_cycles(rules) {
            let rest = self.read_off(rest, None, None, env, descent).await?;
            table.extend(
                rest.into_iter()
                    .filter(|answer| !self.on_cycle(rules, answer)),
            );
            return Ok(table);
        }
        // Of those entries, the ones this read asks for alone: what an
        // entry elects over may read another entry of the component by its
        // key, and that read must not come back to the first.
        let electing: Vec<String> = match self.terms.get(&key_operand) {
            Some(Term::Constant(asked)) => electing
                .into_iter()
                .filter(|key| matches!(asked, Value::String(asked) if asked == key))
                .collect(),
            _ => electing.into_iter().collect(),
        };
        if electing.is_empty() {
            return Ok(table);
        }

        table.extend(
            self.read_off(rules.clone(), Some(electing), None, env, descent)
                .await?,
        );
        Ok(table)
    }

    /// `rules` for this read where no cycle yields what it reads: those a
    /// read off every cycle takes, of the type it is read under. The rules of
    /// a concept on a cycle are of every type.
    fn off_every_cycle(&self, rules: ConceptRules) -> ConceptRules {
        let on =
            (rules.recursion()).is_some_and(|analysis| analysis.yielding(self) != Yielded::TopDown);
        match on || rules.recursion().is_none() {
            true => rules,
            false => self.of_type(rules).without_recursion(),
        }
    }

    /// The rules of `rules` a read under this read's type takes.
    fn of_type(&self, rules: ConceptRules) -> ConceptRules {
        let field = self.predicate.attribute_field();
        let read = field.and_then(|(_, field)| field.content_type());
        rules.only(|rule| rule.concludes_for(read))
    }

    /// Every candidate the cycles yield for this read, as the types it
    /// declares read them ([`fixpoint::read_out`]): of a collection read
    /// whole, each entry's from the cycle that yields it.
    async fn cycles<'a, Env>(
        &self,
        rules: &ConceptRules,
        env: &'a Env,
        descent: &Descent<'a>,
    ) -> Result<Vec<fixpoint::Answer>, EvaluationError>
    where
        Env: crate::Scope<'a>,
    {
        let Some(analysis) = rules.recursion() else {
            return Ok(Vec::new());
        };
        let (cycles, part) = match analysis.yielding(self) {
            Yielded::TopDown => (Vec::new(), false),
            Yielded::By(on) => (vec![on], false),
            Yielded::InPart(cycles) => (cycles, true),
        };
        let mut table = Vec::new();
        for on in cycles {
            let root = &self.predicate;
            let mut rows = match rules.continuation() {
                Some(continuation) => {
                    Box::pin(continuation.rows(root, analysis, on, env, descent)).await?
                }
                None => {
                    Box::pin(fixpoint::evaluate_within(root, analysis, on, env, descent)).await?
                }
            };
            if part {
                rows.retain(|answer| {
                    entry_named(answer).is_some_and(|key| analysis.yields(root, key, on))
                });
            }
            table.extend(rows);
        }
        Ok(fixpoint::read_out(table, &self.predicate))
    }

    /// The rules of the entries no cycle yields, for a read of a whole
    /// collection that cycles yield some of; `None` for any other read.
    fn beside_cycles(&self, rules: &ConceptRules) -> Option<ConceptRules> {
        let analysis = rules.recursion()?;
        let Yielded::InPart(cycles) = analysis.yielding(self) else {
            return None;
        };
        let concluded = |rule: &DeductiveRule| match rule.origin()?.key.as_ref()? {
            Term::Constant(Value::String(key)) => Some(key.clone()),
            _ => None,
        };
        let rest = self.of_type(rules.clone()).only(|rule| {
            concluded(rule).is_none_or(|key| {
                !cycles
                    .iter()
                    .any(|on| analysis.yields(&self.predicate, &key, *on))
            })
        });
        Some(rest)
    }

    /// Whether a cycle yields the entry `answer` is of.
    fn on_cycle(&self, rules: &ConceptRules, answer: &fixpoint::Answer) -> bool {
        let (Some(analysis), Some(key)) = (rules.recursion(), entry_named(answer)) else {
            return false;
        };
        let key = Term::<Any>::Constant(Value::String(key.to_string()));
        analysis.yielded(&self.predicate, Some(&key)) != Yielded::TopDown
    }

    /// The entries this read reads by `rules` as a relation off every cycle
    /// is read ([`relation`](Self::relation)): those at the keys `asked`, or
    /// every one. A `ranking` picks among the candidates of each.
    async fn read_off<'a, Env>(
        &self,
        rules: ConceptRules,
        asked: Option<Vec<String>>,
        ranking: Option<Ranking>,
        env: &'a Env,
        descent: &Descent<'a>,
    ) -> Result<Vec<fixpoint::Answer>, EvaluationError>
    where
        Env: crate::Scope<'a>,
    {
        let Some((name, _)) = self.predicate.attribute_field() else {
            return Ok(Vec::new());
        };
        let mut reduced = Vec::new();
        for rule in rules.reducing() {
            let own = ptr::eq(rule, rules.implicit());
            let rows = reduce_rows(rule, &Parameters::new(), env, descent, own).await?;
            reduced.extend(Folded::by(rule, rows));
        }
        let key_operand = The::key_operand(name);
        let key = Term::<Any>::var(&key_operand);
        let mut terms = Parameters::new();
        terms.insert("this".into(), Term::var("this"));
        terms.insert(name.into(), Term::var(name));
        terms.insert(key_operand, key.clone());
        let mut rows = Vec::new();
        match asked {
            Some(asked) => {
                for entry in asked {
                    let mut row = Match::new();
                    row.bind(&key, Value::String(entry))?;
                    rows.push(Ok(row));
                }
            }
            None => rows.push(Ok(Match::new())),
        }
        let entries = ConceptQuery {
            predicate: self.predicate.clone(),
            terms,
        };
        let read: Vec<Match> = Box::pin(entries.relation(
            rules,
            reduced,
            ranking,
            stream::iter(rows),
            env,
            None,
            Some(Kept(lens(&self.terms))),
            descent.clone(),
        ))
        .try_collect()
        .await?;
        let read = read.iter().filter_map(|row| {
            let standing = row.standing_of(name).or_else(|| row.standing());
            Some(fixpoint::Answer::new(
                fixpoint::project(&self.predicate, row)?,
                standing,
            ))
        });
        // Each keeps the number it holds, which one written out is met by.
        Ok(fixpoint::read_out(read.collect(), &self.predicate))
    }

    /// The key ranges a comparison with a constant gives this read's scans
    /// for the values `row` binds ([`bounds`](Self::bounds)): none where the
    /// rule proved nothing, or where `ranged` is false, for a read that
    /// elects or widens.
    fn proved_bounds(
        &self,
        row: &Match,
        ranges: Option<&Ranges>,
        ranged: bool,
    ) -> Vec<(String, Kind)> {
        match ranges.and_then(|ranges| ranges.proved.as_ref()) {
            Some(proved) if ranged => self.bounds(row, proved),
            _ => Vec::new(),
        }
    }

    /// The plan of this read's `rules` for `row`, its scans ranged by
    /// `bounds` and narrowed by `narrowing`. A plan with no range comes from
    /// the rules' cache.
    fn ranged_plan(
        &self,
        rules: &ConceptRules,
        seeds: &Parameters,
        row: &Match,
        bounds: &[(String, Kind)],
        narrowing: Option<&ConceptNarrowing>,
    ) -> Arc<Disjunction> {
        if ConceptNarrowing::reads_stored(narrowing) && rules.plans_implicit() {
            return Arc::new(rules.plan(seeds, row).reading_stored());
        }
        if bounds.is_empty() {
            return narrow_arc_disjunction(rules.plan(seeds, row), narrowing);
        }
        let mut ranged = Environment::new();
        for (field, _) in bounds {
            ranged.add(field.clone());
        }
        Arc::new(narrow_disjunction(
            rules.plan_ranged(seeds, row, &ranged).bounded(bounds),
            narrowing,
        ))
    }

    /// The rows of this read for each of `rows`, each read by a plan of its
    /// own that ranges its collections' scans by the bounds that row binds
    /// ([`relative_bounds`](Self::relative_bounds), with the constant ones of
    /// [`bounds`](Self::bounds)). One plan for all rows would read the first
    /// row's range for every row. A plan of the same shape comes from the
    /// rules' cache, so a row costs its own read and little else.
    ///
    /// A read that elects, widens or folds does not come here.
    fn read_each_row<'a, Env>(
        &self,
        rules: ConceptRules,
        rows: Pin<Box<dyn Selection + 'a>>,
        env: &'a Env,
        ranges: Option<Arc<Ranges>>,
        narrowing: Option<Arc<ConceptNarrowing>>,
        descent: Descent<'a>,
    ) -> Pin<Box<dyn Selection + 'a>>
    where
        Env: crate::Scope<'a>,
    {
        let app = self.clone();
        Box::pin(try_stream! {
            let seeds = app.seeds(false);
            for await each in rows {
                let input = each?;
                let mut bounds = app.proved_bounds(&input, ranges.as_deref(), true);
                if let Some(relative) = Ranges::relative(ranges.as_deref()) {
                    app.relative_bounds(&input, relative, &mut bounds);
                }
                let plan = app.ranged_plan(&rules, &seeds, &input, &bounds, narrowing.as_deref());
                let exact = narrowing.clone().filter(|n| !n.exact_fields.is_empty());
                let single = stream::once(async move { Ok(input) });
                let reading = Reading { elect: None, widen: false, declared: None, stored: false, exact };
                for await merged in app.through(&plan, single, env, reading, descent.clone()) {
                    yield merged?;
                }
            }
        })
    }

    /// Evaluate `plan` once for every row of `rows`: each row is renamed
    /// into this concept's parameters in a scope nested in it, and each
    /// result is merged back into the row it came from, as `reading`
    /// says ([`Reading`]).
    fn through<'a, Env, M: Selection + 'a>(
        &self,
        plan: &Disjunction,
        rows: M,
        env: &'a Env,
        reading: Reading,
        descent: Descent<'a>,
    ) -> Pin<Box<dyn Selection + 'a>>
    where
        Env: crate::Scope<'a>,
    {
        // Erased at the entry; see `evaluate`.
        self.through_erased(plan, Box::pin(rows), env, reading, descent)
    }

    fn through_erased<'a, Env>(
        &self,
        plan: &Disjunction,
        rows: Pin<Box<dyn Selection + 'a>>,
        env: &'a Env,
        reading: Reading,
        descent: Descent<'a>,
    ) -> Pin<Box<dyn Selection + 'a>>
    where
        Env: crate::Scope<'a>,
    {
        let Reading {
            elect,
            widen,
            declared,
            stored,
            exact,
        } = reading;
        let key_operand = entry_key();
        let into = self.seeds(elect.is_some());
        let back = self.terms.clone();
        // A set-widened read keeps every caller to tell, once the plan
        // has run, which of them nothing matched.
        let callers: Arc<Mutex<Vec<Arc<Match>>>> = Arc::new(Mutex::new(Vec::new()));
        let kept = callers.clone();
        let scoped = rows.map(move |each| {
            let mut input = each?;
            // Every result merges back into a clone of this row: share its
            // bindings rather than copy them into each.
            input.share();
            let inner = extract_parameters(&input, &into)
                .map_err(|e| EvaluationError::Store(e.to_string()))?;
            let caller = Arc::new(input);
            if widen {
                kept.lock().expect("callers lock").push(caller.clone());
            }
            Ok(inner.within(caller))
        });
        let results = plan.clone().evaluate_within(scoped, env, descent);
        if elect.is_none() && !widen {
            return Box::pin(results.filter_map(move |result| {
                let merged = result.and_then(|mut result| {
                    let caller = result.take_caller().ok_or_else(|| {
                        EvaluationError::Store(
                            "a concept's result lost the row it was evaluated for".to_string(),
                        )
                    })?;
                    if let Some(kind) = &declared
                        && !read_bound_as(kind, &mut result, stored)?
                    {
                        return Ok(None);
                    }
                    let exact_fields = exact.as_deref().map_or(&[][..], |n| &n.exact_fields);
                    merge_parameters(&caller, &result, &back, exact_fields)
                        .map_err(|e| EvaluationError::Store(e.to_string()))
                });
                future::ready(merged.transpose())
            }));
        }
        // An attribute concept read under its cardinality: what the
        // cardinality
        // keeps of an entity's candidates leaves here, elected from the
        // stored row and every derived candidate alike. The candidates
        // for an entity arrive in no particular order, so the election
        // buffers the results of the whole input.
        let lens = lens(&back);
        Box::pin(try_stream! {
            let mut groups: Groups = BTreeMap::new();
            let mut matched: HashSet<usize> = HashSet::new();
            let asked = back.get(ConceptDescriptor::VALUE).filter(|_| elect.is_some());
            let elects = elect.as_ref().is_some_and(Election::elects);
            // An election compares the number concluded, which a type that
            // reads each value as itself leaves as it is.
            let holds = elects && declared.as_ref().is_some_and(matching::reads_several);
            for await result in results {
                let mut result = result?;
                let caller = result.take_caller().ok_or_else(|| {
                    EvaluationError::Store(
                        "a concept's result lost the row it was evaluated for".to_string(),
                    )
                })?;
                let caller_id = Arc::as_ptr(&caller) as usize;
                // Met by the number the rule concluded, before the field's
                // type reads it; what the election leaves is asked, so a
                // number met does not stand where another won its cell.
                let written = asked.and_then(|asked| written_as(asked, &caller));
                let met = written.as_ref().is_none_or(|written| {
                    result
                        .value_of(ConceptDescriptor::VALUE)
                        .is_some_and(|value| matching::Asked::Written(written).met_by(value))
                });
                if !met && !elects {
                    continue;
                }
                let held = match holds {
                    true => result.value_of(ConceptDescriptor::VALUE).cloned(),
                    false => None,
                };
                if let Some(kind) = &declared
                    && !read_bound_as(kind, &mut result, stored)?
                {
                    continue;
                }
                // A value the caller's variable does not read is no fact
                // of the attribute it asks for: it is not elected among,
                // and the entity is not one a set-widened read matched.
                if let Some(kind) = &lens
                    && let Some(Binding::Present(value)) = result.get(ConceptDescriptor::VALUE)
                    && !kind.reads(value)
                {
                    continue;
                }
                matched.insert(caller_id);
                if elect.is_none() {
                    let exact_fields = exact.as_deref().map_or(&[][..], |n| &n.exact_fields);
                    let merged = merge_parameters(&caller, &result, &back, exact_fields)
                        .map_err(|e| EvaluationError::Store(e.to_string()))?;
                    if let Some(merged) = merged {
                        yield merged;
                    }
                    continue;
                }
                let this = match result.lookup(&Term::<Any>::var("this")) {
                    Ok(Binding::Present(value)) => value,
                    _ => continue,
                };
                let value = match (held, result.lookup(&Term::<Any>::var(ConceptDescriptor::VALUE))) {
                    (Some(held), Ok(Binding::Present(_))) => held,
                    (None, Ok(Binding::Present(value))) => value,
                    _ => continue,
                };
                let identity = match result.lookup(&Term::<Any>::var(key_operand)) {
                    Ok(Binding::Present(key)) => encode_value(&key)?,
                    _ => Vec::new(),
                };
                // Per entity: this election is of a covering rule's rows,
                // and no keyed collection has one (`RuleRegistry::exact`),
                // so no candidate here holds a key.
                let key = (caller_id, entity_key(&this)?);
                // A derived value stands as the newest fact its
                // derivation consumed. It is cited on the value, so the
                // caller's variable carries it out with the row: a read
                // further up that picks the newest of these candidates
                // has their standings to pick by.
                let standing = result
                    .standing_of(ConceptDescriptor::VALUE)
                    .or_else(|| result.standing());
                if result.standing_of(ConceptDescriptor::VALUE).is_none()
                    && let Some(standing) = &standing
                {
                    result.cite_variable_standing(
                        &Arc::from(ConceptDescriptor::VALUE),
                        standing.clone(),
                    );
                }
                groups.entry(key).or_default().push(Entry {
                    standing,
                    value,
                    identity,
                    carrier: (result, caller, written.map(|written| Box::new((written, met)))),
                });
            }
            if let Some(election) = &elect {
                for (_, entries) in groups {
                    for (mut result, caller, written) in election.resolve(entries)?.0 {
                        if let Some(written) = written {
                            let (written, met) = *written;
                            if !met {
                                continue;
                            }
                            result.rebind(ConceptDescriptor::VALUE, written);
                        }
                        if !agrees(&result, &caller, &back, &[ConceptDescriptor::VALUE, key_operand])? {
                            continue;
                        }
                        let exact_fields = exact.as_deref().map_or(&[][..], |n| &n.exact_fields);
                        let merged =
                            merge_parameters(&caller, &result, &back, exact_fields)
                            .map_err(|e| EvaluationError::Store(e.to_string()))?;
                        if let Some(merged) = merged {
                            yield merged;
                        }
                    }
                }
            }
            if widen {
                let callers = mem::take(&mut *callers.lock().expect("callers lock"));
                for caller in callers {
                    if !matched.contains(&(Arc::as_ptr(&caller) as usize)) {
                        let row = widened(&caller, &back)?;
                        if let Some(row) = row {
                            yield row;
                        }
                    }
                }
            }
        })
    }

    /// Evaluate an attribute concept some rule derives. Per input row,
    /// the candidates for the attribute are gathered from every source
    /// at once: the stored scan and any attribute-headed rule evaluated
    /// in scope, every head split from a source rule through the rows
    /// its body was remembered to yield, and every fold's rows. A
    /// cardinality-one attribute keeps one candidate per entity, the
    /// best standing then the greatest value; a cardinality-many one
    /// keeps every distinct value. One row is built per survivor,
    /// citing the facts it came from, and a set-widened read yields an
    /// `Absent` row where nothing survived.
    #[allow(clippy::too_many_arguments)]
    fn relation<'a, Env, M: Selection + 'a>(
        self,
        rules: ConceptRules,
        reduced: Vec<Folded>,
        ranking: Option<Ranking>,
        rows: M,
        env: &'a Env,
        narrowing: Option<Arc<ConceptNarrowing>>,
        kept: Option<Kept>,
        descent: Descent<'a>,
    ) -> impl Selection + 'a
    where
        Env: crate::Scope<'a>,
    {
        let app = self;
        try_stream! {
                    let mut rows = Box::pin(rows);
                    let Some(first) = rows.next().await else {
                        return;
                    };
                    let first = first?;
                    // The plan of the rules as they are, made when an input first
                    // reads them so: a read whose every input names a layer reads
                    // only the rules rewritten within it.
                    let mut stored: Option<Arc<Disjunction>> = None;
                    // The layer the field reads, and whether a read asks if a fact
                    // was deduced or its cause: a deduced candidate knows its
                    // layer, and is narrowed or bound by it as a stored one is by
                    // its scan. `None` for a read asking none of them, which
                    // narrows and binds nothing more than it did before layers.
                    let reads = Reads::of(&app);
                    let asks_layer = reads.as_ref().is_some_and(|reads| reads.layer.is_some());
                    // A read naming a layer evaluates the rules within it, by a
                    // plan made when an input first asks for that layer, or for
                    // each ([`ConceptRules::within_layer`]).
                    let mut within: Vec<(Within, ConceptRules, Arc<Disjunction>)> = Vec::new();
                    let widen = app.widens();
                    let keeps = kept.is_some();
                    let lens = match kept {
                        Some(Kept(lens)) => lens,
                        None => lens(&app.terms),
                    };
                    let declared = declared(&app.predicate);
                    let election = match app.predicate.attribute_field() {
                        Some((_, field)) => Election::of(field),
                        None => Election::plain(Cardinality::One),
                    };
                    let this_term = app.terms.get("this").cloned();
                    let key_operand = entry_key();
                    let key_term = app
                        .predicate
                        .attribute_field()
                        .filter(|(_, field)| matches!(field.the(), The::Collection { .. }))
                        .and_then(|_| app.terms.get(key_operand).cloned());
                    let relation_name = || {
                        app.predicate
                            .attribute_field()
                            .map(|(_, field)| field.the().to_string())
                            .unwrap_or_default()
                    };
                    // Which conjunction of the plan reads the stored claims; each
                    // other is an installed head's, whose write may spell a layer.
                    let stored_first = rules.plans_implicit();
                    // A read of every candidate, or one picking among them
                    // itself, elects as it says and not as the relation does.
                    let electors = match ranking.is_none() && election.elects() {
                        true => Electors::of(&rules, [&declared, &lens]),
                        false => Electors::default(),
                    };
                    let holds = ConceptNarrowing::reads_stored(narrowing.as_deref());
                    // One that is elected among, or picked from, keeps the number
                    // stored until the winner stands, by which it ties. A type that
                    // reads each value as itself reads it at once.
                    let electing = (ranking.is_some() || election.elects())
                        && declared.as_ref().is_some_and(matching::reads_several);
                    let held = holds || electing;

                    // The survivors of an election no input row informed: an input
                    // binding none of the query's variables asks the same question
                    // as every other such input, so it is answered once.
                    let mut unconditional: Option<Vec<Candidate>> = None;

                    let rows = stream::once(async { Ok(first) }).chain(rows);
                    for await input in rows {
                        let input = input?;
                        let written = written_out(&app.terms, &input);
                        let independent = app
                            .terms
                            .iter()
                            .all(|(_, term)| term.name().is_none() || !input.contains(term));
                        if independent && let Some(survivors) = &unconditional {
                            if survivors.is_empty() && widen {
                                let row = widened(&input, &app.terms)?;
                                if let Some(row) = row {
                                    yield row;
                                }
                                continue;
                            }
                            for candidate in survivors.clone() {
                                if let Some(merged) = merge_candidate(&input, &app.terms, candidate, written.as_ref(), key_operand, reads.as_deref())? {
                                    yield merged;
                                }
                            }
                            continue;
                        }
                        // The entity the caller bound, if any: a constant, or a
                        // variable an earlier premise bound.
                        let entity: Option<Value> = match &this_term {
                            Some(Term::Constant(value)) => Some(value.clone()),
                            Some(term @ Term::Variable { name: Some(name), .. }) if input.contains(term) => {
                                input.value_of(name).cloned()
                            }
                            _ => None,
                        };
                        // The key of the entry the caller asks for, if any: a
                        // head concluding the entry at another text key derives
                        // nothing for it, and its body is not evaluated.
                        let asked_key: Option<Value> = match &key_term {
                            Some(Term::Constant(value)) => Some(value.clone()),
                            Some(term @ Term::Variable { name: Some(name), .. }) if input.contains(term) => {
                                input.value_of(name).cloned()
                            }
                            _ => None,
                        };

                        // What the read asks of this input's candidates: a read
                        // asking for one layer, or binding each, evaluates the
                        // rules within that layer.
                        let asked = reads.as_deref().map(|reads| reads.asked(&input));
                        let reading = asked.as_ref().and_then(Asked::within);
                        let in_layer = !matches!(reading, None | Some(Within::Places));
                        let (planned, conjunctions) = match reading {
                            Some(reading) => {
                                let at = match within.iter().position(|(read, _, _)| *read == reading) {
                                    Some(at) => at,
                                    None => {
                                        let layered = rules.within_layer(&reading)?;
                                        let plan = narrow_arc_disjunction(
                                            layered.plan(&app.seeds(true), &input),
                                            narrowing.as_deref(),
                                        );
                                        let plan = match (held || written.is_some(), stored_first) {
                                            (true, true) => Arc::new(plan.reading_stored()),
                                            _ => plan,
                                        };
                                        within.push((reading, layered, plan));
                                        within.len() - 1
                                    }
                                };
                                let (_, layered, plan) = &within[at];
                                (layered, plan.conjunctions())
                            }
                            None => {
                                let plan = stored.get_or_insert_with(|| {
                                    let plan = narrow_arc_disjunction(rules.plan(&app.seeds(true), &input), narrowing.as_deref());
                                    match (held || written.is_some(), stored_first) {
                                        (true, true) => Arc::new(plan.reading_stored()),
                                        _ => plan,
                                    }
                                });
                                (&rules, plan.conjunctions())
                            }
                        };
                        let mut candidates: Vec<Candidate> = Vec::new();
                        // The deductions of this input that lie in no one layer,
                        // which a read asking for the layer leaves out.
                        let mut left_out: BTreeSet<Unplaced> = BTreeSet::new();
                        // Those of them that hold within every layer all the same
                        // (a body reading each layer), which are elected among
                        // before they are left out.
                        let mut nowhere: Vec<(Candidate, Unplaced)> = Vec::new();
                        let read = Box::pin(app.alternatives(
                            &conjunctions,
                            stored_first,
                            &input,
                            entity.as_ref(),
                            asked_key.as_ref(),
                            env,
                            &descent,
                        ))
                        .await?;
                        for (index, (conjunction, read)) in conjunctions.into_iter().zip(read).enumerate() {
                            // The installed head this conjunction evaluates, if it
                            // is not the stored scan's.
                            let head = match (stored_first, index) {
                                (true, 0) => None,
                                (true, at) => Some(at - 1),
                                (false, at) => Some(at),
                            };
                            let unbound = head.is_some_and(|at| planned.unbound(at));
                            match (conjunction.steps.as_slice(), read) {
                                (_, Alternative::Another) => continue,
                                ([Plan::Recall(_, recall)], Alternative::Shared(shared)) => {
                                    let seeded = seeded_by(recall, entity.as_ref());
                                    for (index, row) in shared.iter().enumerate() {
                                        let read = |term: &Term<Any>| match row.lookup(term) {
                                            Ok(Binding::Present(value)) => Some(value),
                                            _ => None,
                                        };
                                        // A head is about an entity, and an
                                        // entry's key is a text.
                                        let Some(this @ Value::Entity(_)) = read(&recall.entity) else {
                                            continue;
                                        };
                                        // A seeded run's rows are the entity's; only
                                        // the free run of a constant entity is
                                        // matched against the entity asked for.
                                        if seeded.is_none()
                                            && entity.as_ref().is_some_and(|asked| {
                                                asked.identity_key() != this.identity_key()
                                            })
                                        {
                                            continue;
                                        }
                                        let Some(value) = read(&recall.value) else { continue };
                                        let key = match &recall.key {
                                            Some(operand) => match read(operand) {
                                                Some(key @ Value::String(_)) => Some(key),
                                                _ => continue,
                                            },
                                            None => None,
                                        };
                                        let mut standing = recall
                                            .value
                                            .name()
                                            .and_then(|name| row.standing_of(name))
                                            .or_else(|| row.standing());
                                        let spelled = spelled_layer(recall.layer.as_deref(), row);
                                        let unbound = unbound && spelled.is_none();
                                        let placed = match within_layer(in_layer, &spelled, row) {
                                            Some(layer) => Ok(primary_as_none(Some(layer))),
                                            None => candidate_layer(spelled, row.layers().as_slice(), asks_layer),
                                        };
                                        let layer = placed.as_ref().ok().copied().flatten();
                                        lie_in(&mut standing, layer);
                                        let mut candidate = Candidate {
                                            entity: encode_value_owned(&this),
                                            source: Source::Shared(shared.clone(), index),
                                            this,
                                            value,
                                            key,
                                            standing,
                                            layer,
                                            deduced: true,
                                            met: true,
                                            unbound,
                                        };
                                        electors.rank(head, &mut candidate);
                                        if placed.is_ok() {
                                            candidates.push(candidate);
                                            continue;
                                        }
                                        let rule = head
        .and_then(|at| planned.planned().nth(at))
        .and_then(DeductiveRule::source_identity);
                                        let unplaced = unplaced(rule, relation_name(), row.layers().as_slice());
                                        match unbound {
                                            true => nowhere.push((candidate, unplaced)),
                                            false => {
                                                left_out.insert(unplaced);
                                            }
                                        }
                                    }
                                }
                                (_, read) => {
                                    let results = match read {
                                        Alternative::Owned(rows) => rows,
                                        _ => Vec::new(),
                                    };
                                    // The layer an installed head's write spells,
                                    // looked up once for all its rows.
                                    let write_layer = head
                                        .and_then(|at| planned.planned().nth(at))
                                        .and_then(DeductiveRule::write_layer);
                                    for row in results {
                                        let Some(this) = row.value_of("this").cloned() else { continue };
                                        let Some(value) = row.value_of(ConceptDescriptor::VALUE).cloned() else {
                                            continue;
                                        };
                                        let key = row.value_of(key_operand).cloned();
                                        if key.as_ref().is_some_and(|key| !matches!(key, Value::String(_))) {
                                            continue;
                                        }
                                        let mut standing = row
                                            .standing_of(ConceptDescriptor::VALUE)
                                            .or_else(|| row.standing());
                                        // The stored scan's row lies where its claim
                                        // was read from; a head's, where its write
                                        // says, or where what it cites lies.
                                        let mut unbound = unbound;
                                        let placed = match head {
                                            None => Ok(standing
                                                .as_ref()
                                                .and_then(|standing| primary_as_none(standing.layer))),
                                            Some(_) => {
                                                let spelled = spelled_layer(write_layer, &row);
                                                unbound &= spelled.is_none();
                                                let placed = match within_layer(in_layer, &spelled, &row) {
                                                    Some(layer) => Ok(primary_as_none(Some(layer))),
                                                    None => candidate_layer(spelled, row.layers().as_slice(), asks_layer),
                                                };
                                                lie_in(&mut standing, placed.as_ref().ok().copied().flatten());
                                                placed
                                            }
                                        };
                                        let unplaced = placed.is_err().then(|| {
                                            let rule = head
        .and_then(|at| planned.planned().nth(at))
        .and_then(DeductiveRule::source_identity);
                                            unplaced(rule, relation_name(), row.layers().as_slice())
                                        });
                                        let mut candidate = Candidate {
                                            entity: encode_value_owned(&this),
                                            source: Source::Owned(row),
                                            this,
                                            value,
                                            key,
                                            standing,
                                            layer: placed.ok().flatten(),
                                            deduced: head.is_some(),
                                            met: true,
                                            unbound,
                                        };
                                        electors.rank(head, &mut candidate);
                                        match unplaced {
                                            None => candidates.push(candidate),
                                            Some(unplaced) if unbound => nowhere.push((candidate, unplaced)),
                                            Some(unplaced) => {
                                                left_out.insert(unplaced);
                                            }
                                        }
                                    }
                                }
                            }
                        }
                        for folded in &reduced {
                            let row = &folded.answer.row;
                            let (Some(this), Some(value)) = (row.get("this"), row.get(ConceptDescriptor::VALUE)) else {
                                continue;
                            };
                            if let Some(bound) = &entity
                                && bound != this
                            {
                                continue;
                            }
                            // A fold lies where the row it chose does; one that
                            // computed a value chose none, and lies in the primary.
                            let read = folded.answer.layers.as_slice();
                            let Ok(layer) = candidate_layer(None, read, asks_layer) else {
                                left_out.insert(unplaced(folded.rule.clone(), relation_name(), read));
                                continue;
                            };
                            let mut standing = folded.answer.standing.clone();
                            lie_in(&mut standing, layer);
                            let mut candidate = Candidate {
                                entity: encode_value_owned(this),
                                this: this.clone(),
                                value: value.clone(),
                                key: row.get(key_operand).cloned(),
                                // A fold that chose one of its inputs stands
                                // as the fact it chose; one that computed a
                                // value cites none, and stands below every
                                // claim.
                                standing,
                                layer,
                                deduced: true,
                                met: true,
                                unbound: false,
                                source: Source::Folded(folded.answer.layers.clone()),
                            };
                            electors.rank(None, &mut candidate);
                            candidates.push(candidate);
                        }
                        // A number written out is met by what is stored or concluded,
                        // before the field's type reads it. A relation of many
                        // values keeps each that is met; under one, or a pick, the
                        // one that wins is asked.
                        if let Some(written) = &written {
                            let asked = matching::Asked::Written(written);
                            for candidate in candidates.iter_mut().chain(nowhere.iter_mut().map(|(candidate, _)| candidate)) {
                                candidate.met = asked.met_by(&candidate.value);
                            }
                            if ranking.is_none() && !election.elects() {
                                candidates.retain(|candidate| candidate.met);
                                nowhere.retain(|(candidate, _)| candidate.met);
                            }
                        }
                        if let Some(kind) = &declared {
                            let reads = |candidate: &mut Candidate| match held {
                                true => kind.reads(&candidate.value),
                                false => read_as(kind, &mut candidate.value),
                            };
                            candidates.retain_mut(|candidate| reads(candidate));
                            nowhere.retain_mut(|(candidate, _)| reads(candidate));
                        }
                        if let Some(lens) = &lens {
                            let unread = declared.as_ref().filter(|_| electing && !holds);
                            let reads = |candidate: &Candidate| lens.reads(&matching::as_read(unread, &candidate.value));
                            candidates.retain(|candidate| reads(candidate));
                            nowhere.retain(|(candidate, _)| reads(candidate));
                        }
                        // A read narrowed to a layer, or to written or deduced
                        // facts, keeps the candidates it asks for before any is
                        // elected, as a scan of that layer reads that layer alone.
                        let asked = match asked {
                            Some(asked) => {
                                candidates.retain(|candidate| asked.admits(candidate));
                                nowhere.retain(|(candidate, _)| asked.admits(candidate));
                                asked
                            }
                            None => Asked::NOTHING,
                        };

                        // A field's pick keeps one candidate per entity, chosen
                        // among all of them; a plain read keeps what the
                        // cardinality keeps. A read binding the layer, or whether
                        // a fact was deduced, elects within each.
                        let elected = |candidates: Vec<Candidate>| match &ranking {
                            Some(ranking) => Ok(pick(candidates, ranking, declared.as_ref().filter(|_| held))),
                            None => elect(electors.elect(candidates)?, &election),
                        };
                        let chosen = |candidates: Vec<Candidate>| match asked.by_place {
                            true => each_placed(candidates, &elected),
                            false => elected(candidates),
                        };
                        // A deduction that holds within every layer competes in
                        // each, wherever it is answered.
                        let mut survivors = if !nowhere.is_empty() || candidates.iter().any(|each| each.unbound) {
                            let among = Among { asked: &asked, chosen: &chosen };
                            let (survivors, unanswered) = among.elect(candidates, nowhere)?;
                            left_out.extend(unanswered);
                            survivors
                        } else {
                            if asked.elects_apart() {
                                for candidate in &mut candidates {
                                    let apart = asked.apart(candidate);
                                    candidate.entity = cell(&candidate.entity, &apart);
                                }
                            }
                            chosen(candidates)?
                        };
                        if electing
                            && !holds
                            && !keeps
                            && let Some(kind) = &declared
                        {
                            for survivor in &mut survivors {
                                read_as(kind, &mut survivor.value);
                            }
                        }
                        if !left_out.is_empty() {
                            Provider::<LeaveOut>::execute(env, mem::take(&mut left_out)).await;
                        }
                        if independent {
                            unconditional = Some(survivors.clone());
                        }
                        if survivors.is_empty() && widen {
                            let row = widened(&input, &app.terms)?;
                            if let Some(row) = row {
                                yield row;
                            }
                            continue;
                        }
                        for candidate in survivors {
                            if let Some(merged) = merge_candidate(&input, &app.terms, candidate, written.as_ref(), key_operand, reads.as_deref())? {
                                yield merged;
                            }
                        }
                    }
                }
    }

    /// Read this attribute concept, which `rules` derive, as an attribute
    /// read reads it: every candidate the stored claims and the rules
    /// offer, narrowed and bound by the layer, whether each was deduced,
    /// and its cause, as the terms ask (see [`DEDUCED`] and [`CAUSE`]),
    /// and elected under the field's cardinality or by `ranking`.
    ///
    /// A relation on a cycle of rules is read by its fixpoint, which
    /// keeps no layer, deduction or cause of a row: a read asking for
    /// any of them there is refused, but a read naming its layer by a
    /// constant, which reads the fixpoint as a read naming none does. A
    /// `ranking` picks among the rows of the finished fixpoint.
    pub(crate) fn read_relation<'a, Env, M: Selection + 'a>(
        self,
        rules: ConceptRules,
        ranking: Option<Ranking>,
        selection: M,
        env: &'a Env,
        descent: Descent<'a>,
    ) -> Pin<Box<dyn Selection + 'a>>
    where
        Env: crate::Scope<'a>,
    {
        let selection: Pin<Box<dyn Selection + 'a>> = Box::pin(selection);
        let rules = self.off_every_cycle(rules);
        if rules.recursion().is_some() {
            // A read naming one layer by a constant reads the fixpoint
            // as a read naming none does, as a concept on a cycle read
            // `:in` a layer does: a read naming no layer in the notation
            // names the primary (decision A', taken by agents 2026-12-20,
            // to confirm), and must answer where it answered before. A
            // layer the read binds is still refused: no row holds one.
            let asks = !(self.layer_free() || self.layer_constant() || self.reads_by_place())
                || self.terms.get(DEDUCED).is_some()
                || self.terms.get(CAUSE).is_some();
            if asks {
                let relation = self
                    .predicate
                    .attribute_field()
                    .map(|(_, field)| field.the().to_string())
                    .unwrap_or_default();
                return Box::pin(stream::once(future::ready(Err(EvaluationError::Store(
                    format!(
                        "`{relation}` is derived on a cycle of rules, whose rows keep no layer, \
                         cause or whether they were deduced: an attribute read asking \
                         for one is not supported there"
                    ),
                )))));
            }
            return match ranking {
                Some(ranking) => {
                    let descent = descent.root();
                    let selection = Input::within(descent.clone(), selection);
                    let identity = self.identity();
                    Box::pin(Nested::within(
                        descent.clone(),
                        identity,
                        Box::pin(self.pick_of_cycle(rules, ranking, selection, env, descent)),
                    ))
                }
                None => Box::pin(self.evaluate_proved(selection, env, None, None, descent)),
            };
        }
        // The rows are boxed for the read to hand to its driver, and what
        // reads the relation is held in that box, where it had a box of
        // its own.
        let descent = descent.root();
        let selection = Input::within(descent.clone(), selection);
        let identity = self.identity();
        let reading = descent.clone();
        Box::pin(Nested::within(
            descent,
            identity,
            Box::pin(try_stream! {
                let mut reduced: Vec<Folded> = Vec::new();
                for rule in rules.reducing() {
                    let rows = reduce_rows(rule, &self.terms, env, &reading, false).await?;
                    reduced.extend(Folded::by(rule, rows));
                }
                for await row in self.relation(rules, reduced, ranking, selection, env, None, None, reading) {
                    yield row?;
                }
            }),
        ))
    }

    /// Read this attribute concept, which is on a cycle of rules, picking
    /// one value of each entity by `ranking`: among every row its fixpoint
    /// holds, before the caller's bindings narrow them, as a relation on no
    /// cycle is picked from its candidates. A row stands as the newest fact
    /// its derivations consumed, which decides between equal values.
    fn pick_of_cycle<'a, Env, M: Selection + 'a>(
        self,
        rules: ConceptRules,
        ranking: Ranking,
        selection: M,
        env: &'a Env,
        descent: Descent<'a>,
    ) -> impl Selection + 'a
    where
        Env: crate::Scope<'a>,
    {
        try_stream! {
            let mut selection = Box::pin(selection);
            let Some(first) = selection.next().await else {
                return;
            };
            let first = first?;
            // What the type of the field or of the caller's variable does
            // not read is a value of another attribute, and is no candidate.
            let mut table = Box::pin(self.cycles(&rules, env, &descent)).await?;
            let lens = lens(&self.terms);
            table.retain(|answer| {
                answer.row.get(ConceptDescriptor::VALUE).is_some_and(|value| {
                    lens.as_ref().is_none_or(|kind| kind.reads(value))
                })
            });
            fixpoint::rank_successions(&mut table, ConceptDescriptor::VALUE);
            let mut picked = pick_rows(table, &ranking, declared(&self.predicate).as_ref());
            if let Some(rest) = self.beside_cycles(&rules) {
                let rest = self.read_off(rest, None, Some(ranking), env, &descent);
                let rest = Box::pin(rest).await?;
                picked.extend(rest.into_iter().filter(|answer| !self.on_cycle(&rules, answer)));
            }
            let widen = self.widens();
            let rows = stream::iter([Ok(first)]).chain(selection);
            for await input in rows {
                let input = input?;
                let mut matched = false;
                // A number written out is met by the number picked, any
                // other by what that reads as.
                let written = fixpoint::written_in(&input, &self.terms);
                for answer in &picked {
                    if let Some(merged) = fixpoint::met(answer, &input, &self.terms, &written)? {
                        matched = true;
                        yield merged;
                    }
                }
                if widen && !matched {
                    let row = widened(&input, &self.terms)?;
                    if let Some(row) = row {
                        yield row;
                    }
                }
            }
        }
    }

    /// What each of the `conjunctions` of a relation's plan finds for `input`,
    /// in their order. What is stored, which the first reads where
    /// `stored_first`, is read beside what the rules derive: each waits on a
    /// remote, and neither for what the other finds. The rules are evaluated
    /// one after the other, since each remembers rows for the next.
    #[allow(clippy::too_many_arguments)]
    async fn alternatives<'a, Env>(
        &self,
        conjunctions: &[&Conjunction],
        stored_first: bool,
        input: &Match,
        entity: Option<&Value>,
        asked_key: Option<&Value>,
        env: &'a Env,
        descent: &Descent<'a>,
    ) -> Result<Vec<Alternative>, EvaluationError>
    where
        Env: crate::Scope<'a>,
    {
        let read = async |conjunction: &Conjunction| match conjunction.steps.as_slice() {
            [Plan::Recall(_, recall)] => match (&recall.key, asked_key) {
                (Some(Term::Constant(key)), Some(asked)) if !key.same_number(asked) => {
                    Ok(Alternative::Another)
                }
                _ => {
                    let seeded = seeded_by(recall, entity);
                    let rows = recall.rows_for_within(seeded, env, descent).await?;
                    Ok::<_, EvaluationError>(Alternative::Shared(rows))
                }
            },
            _ => {
                // Seeded with the caller's entity only: its value is tested
                // after the election.
                let mut scoped = extract_parameters(input, &self.seeds(true))
                    .map_err(|e| EvaluationError::Store(e.to_string()))?;
                scoped.share();
                let rows = conjunction
                    .clone()
                    .evaluate_within(scoped.seed(), env, descent.clone())
                    .try_collect()
                    .await?;
                Ok(Alternative::Owned(rows))
            }
        };
        let in_turn = async |rules: &[&Conjunction]| {
            let mut found = Vec::with_capacity(conjunctions.len());
            for rule in rules {
                found.push(read(rule).await?);
            }
            Ok::<_, EvaluationError>(found)
        };
        match conjunctions {
            [stored, rules @ ..] if stored_first && !rules.is_empty() => {
                let (stored, derived) = join(read(stored), in_turn(rules)).await;
                let stored = stored?;
                let mut found = derived?;
                found.insert(0, stored);
                Ok(found)
            }
            _ => in_turn(conjunctions).await,
        }
    }

    /// The terms that seed a rule's body, and so the terms its plan is
    /// made for. Under an election the caller's value and key, bound or
    /// constant, are tested against what the election yields and never
    /// seed the body: seeding would elect among the candidates that
    /// happen to equal them, or sum only those. A plan made for the
    /// caller's terms as they are would take the value as bound and
    /// order a premise that reads it ahead of the one that binds it.
    fn seeds(&self, elected: bool) -> Parameters {
        let mut seeds = self.terms.clone();
        if elected {
            seeds.remove(ConceptDescriptor::VALUE);
            seeds.remove(entry_key());
        }
        seeds
    }

    /// Whether this query reads its attribute concept set-widened: the
    /// caller's value term admits `Nothing`, so an entity no row
    /// matched yields one row with the value `Absent` instead of none.
    pub(crate) fn layer_free(&self) -> bool {
        self.predicate
            .attribute_field()
            .is_none_or(|(_, field)| field.descriptor().layer().is_none())
    }

    /// Whether this query answers once for each place ([`by_place`]).
    fn reads_by_place(&self) -> bool {
        self.predicate
            .attribute_field()
            .is_some_and(|(_, field)| field.descriptor().layer().is_some_and(by_place))
    }

    /// Whether this query reads its attribute in one layer a constant
    /// names.
    pub(crate) fn layer_constant(&self) -> bool {
        self.predicate
            .attribute_field()
            .is_some_and(|(_, field)| matches!(field.descriptor().layer(), Some(Term::Constant(_))))
    }

    /// Whether this query reads its attribute concept set-widened: the
    /// caller's value term admits `Nothing`, so an entity no row
    /// matched yields one row with the value `Absent` instead of none.
    pub(crate) fn widens(&self) -> bool {
        self.predicate
            .attribute_field()
            .is_some_and(|(name, _)| self.terms.get(name).is_some_and(|term| term.is_optional()))
    }

    /// How this query's rows are elected on their way out, if they
    /// are: the query reads an attribute concept some rule contributes
    /// rows to, so several candidates per entity may arrive and the
    /// cardinality decides what leaves: the newest under one, each
    /// distinct value once under many. A read of a relation nothing
    /// derives is the stored rows as they are, so it elects nothing here.
    fn election(&self, rules: &ConceptRules) -> Option<Election> {
        let (_, field) = self.predicate.attribute_field()?;
        if rules.installed().is_empty() {
            return None;
        }
        Some(Election::of(field))
    }

    /// The fields whose scans can take a bound that this call proved, with
    /// the kind that carries it, given the first row of the call.
    ///
    /// The surrounding rule proved an interval about a variable, and states
    /// it on the term it passes here. `proved` names the variables that a
    /// comparison of that rule filters. An interval on any other term is a
    /// caller's statement of a type, and no comparison would keep the answer
    /// exact. A scan can read by that range when the range cannot change
    /// which rows the concept gives within it:
    ///
    /// - A required field that declares no pick, or `last`. A read under
    ///   cardinality one checks the winner of the cell for each row it
    ///   finds, and a read under cardinality many gives each claim. A pick
    ///   that elects by value (`max`, `min`, `top`) reads every claim of a
    ///   cell to choose one, so a range would change what it chooses.
    /// - A field of one stored relation. A collection takes no bound on its
    ///   value, and it takes one on its key (see [`key_bound`](Self::key_bound)).
    /// - An optional field stays out, because a scan that finds nothing there
    ///   yields an `Absent` row where a value does exist.
    ///
    /// A field that a rule derives has no scan to take the bound, and a kind
    /// that rounds or narrows a number takes none
    /// ([`pushes_interval`](crate::attribute::query::all::pushes_interval)).
    /// The comparison still filters each row, as it does for every field here.
    /// This read binding its number as it is stored or concluded, and the
    /// narrowing that says so; `None` where it reads no relation declared as
    /// a number, and so binds what it holds already.
    pub(crate) fn holding_stored(&self) -> Option<(Self, Arc<ConceptNarrowing>)> {
        let (name, field) = self.predicate.attribute_field()?;
        field
            .content_type()
            .filter(|declared| declared.is_number())?;
        let mut query = self.clone();
        if let Some(bound) = self.terms.get(name).and_then(Term::name) {
            let bound = Term::var(bound.to_string());
            query.terms.insert(name.to_string(), bound);
        }
        let narrowing = ConceptNarrowing {
            fields: Vec::new(),
            exact_fields: Vec::new(),
            stored: true,
        };
        Some((query, Arc::new(narrowing)))
    }

    /// Plan-time narrowing for this concept read: undeclared fields narrowed
    /// by the surrounding rule's `TypeEnv` (keyed by canonical field name),
    /// and whether any declared field is bound to a caller variable carrying a
    /// different kind. Returns `None` in the common case so evaluation pays
    /// only a pointer check.
    pub(crate) fn narrowing(&self) -> Option<Arc<ConceptNarrowing>> {
        // Only a variable the surrounding rule typed narrows a field or
        // asks for an exact one, and one of a listing, which its own term
        // types, named or not: with none, nothing below is looked up.
        let typed = |term: &Term<Any>| match term {
            Term::Variable {
                name,
                descriptor: Any(Some(kind)),
            } => name.is_some() || kind.lists(),
            _ => false,
        };
        if !self.terms.iter().any(|(_, term)| typed(term)) {
            return None;
        }
        let is_attribute = || self.predicate.attribute_field().is_some();
        let mut fields = Vec::new();
        let mut exact_fields = Vec::new();
        for (name, field) in self.predicate.with().iter() {
            let Some(Term::Variable {
                name: named,
                descriptor: Any(Some(kind)),
            }) = self.terms.get(name)
            else {
                continue;
            };
            if named.is_none() && !kind.lists() {
                continue;
            }
            // A listing is of fewer values than any type a field declares,
            // so it narrows a declared field as it does an undeclared one:
            // what it does not list is passed over before the election.
            if let Some(declared) = field.content_type()
                && !kind.lists()
            {
                if !declared.is_number() {
                    continue;
                }
                if !declared.is_view()
                    && matches!(kind, Kind::Primitive(p) if p.required() == Primitive::from(declared))
                {
                    continue;
                }
                let stripped = kind.without_interval();
                if can_round_declared(declared, &stripped) {
                    let canonical = if is_attribute() {
                        ConceptDescriptor::VALUE.to_string()
                    } else {
                        name.to_string()
                    };
                    exact_fields.push(canonical);
                }
                continue;
            }
            if matches!(kind, Kind::Primitive(p) if *p == Primitive::ALL || *p == Primitive::ANY) {
                continue;
            }
            let stripped = kind.without_interval();
            if matches!(
                stripped,
                Kind::Primitive(p) if p == Primitive::ALL || p == Primitive::ANY
            ) {
                continue;
            }
            let canonical = if is_attribute() {
                ConceptDescriptor::VALUE.to_string()
            } else {
                name.to_string()
            };
            fields.push((canonical, stripped));
        }
        if fields.is_empty() && exact_fields.is_empty() {
            None
        } else {
            Some(Arc::new(ConceptNarrowing {
                stored: false,
                fields,
                exact_fields,
            }))
        }
    }

    fn bounds(&self, first: &Match, proved: &Environment) -> Vec<(String, Kind)> {
        let mut bounds = Vec::new();
        for (name, field) in self.predicate.with().iter() {
            if matches!(field.the(), The::Collection { .. }) {
                bounds.extend(self.key_bound(name, field, first, proved));
                continue;
            }
            let Some(term) = self.terms.get(name) else {
                continue;
            };
            if first.contains(term) || !takes_bound(field, term, proved) {
                continue;
            }
            if let Some(kind) = term.kind() {
                bounds.push((name.to_string(), kind));
            }
        }
        bounds
    }

    /// The estimate of this concept read with its entity and every field
    /// free, when one of its fields takes a range that a comparison of the
    /// surrounding rule proved, as [`bounds`](Self::bounds) admits it at
    /// evaluation: a field's scan by a range of its value, or a collection's
    /// by a range of its key ([`key_bound`](Self::key_bound)). That field's
    /// scan reads the range, and each other field is looked up for each
    /// entity it finds. Without it, the concept costs as a scan of a whole
    /// attribute, or a collection as a scan of its whole domain, and the
    /// planner would order it after a concept that nothing narrows, or by
    /// the order the rule lists them in.
    ///
    /// `None` when the entity or a field is bound, where
    /// [`estimate`](Self::estimate) leads with what is bound, and when no
    /// field takes a range. The planner cannot see that a rule derives a
    /// concept, so a derived field is costed as narrowed though no range
    /// reaches its rows; its answers are the same.
    pub(crate) fn narrowed_estimate(
        &self,
        env: &Environment,
        proved: &Environment,
    ) -> Option<usize> {
        let bound = |name: &str| self.terms.get(name).is_some_and(|term| term.is_bound(env));
        if bound("this") || self.predicate.with().iter().any(|(name, _)| bound(name)) {
            return None;
        }
        let unbound = Match::new();
        let (lead, _) = self.predicate.with().iter().find(|(name, field)| {
            self.key_bound(name, field, &unbound, proved).is_some()
                || self
                    .terms
                    .get(name)
                    .is_some_and(|term| takes_bound(field, term, proved))
        })?;
        let mut total = CONCEPT_OVERHEAD + RANGE_SCAN_COST;
        for (name, field) in self.predicate.with().iter() {
            if name != lead {
                total += field.estimate(true, false);
            }
        }
        Some(total)
    }

    /// Adds to `bounds` the key ranges that comparisons of two variables
    /// give the scans of this read's collections, for the values `row`
    /// binds: for each collection field whose key a [`RelativeBound`]
    /// compares with a variable `row` binds to a text, the attribute
    /// variable of its scan, with the range of the entries between those
    /// keys. Where `bounds` already ranges that scan, by a constant
    /// ([`key_bound`](Self::key_bound)), the two ranges meet in its one
    /// entry, since a scan takes one range. Whether it added any.
    ///
    /// As in [`key_bound`](Self::key_bound), a range of the key is the same
    /// range of the attribute, since an entry's attribute is the domain, a
    /// `/` and the key, and it excludes whole cells, so it holds under every
    /// pick. A bound that is not a text, or that cannot be an attribute,
    /// gives no range on its side. The comparison stays in the rule and
    /// filters each row, so a bound that gives no range reads more rows,
    /// never other answers.
    fn relative_bounds(
        &self,
        row: &Match,
        relative: &[RelativeBound],
        bounds: &mut Vec<(String, Kind)>,
    ) -> bool {
        let mut added = false;
        for (name, field) in self.predicate.with().iter() {
            let The::Collection { domain, .. } = field.the() else {
                continue;
            };
            let Some(key) = self.terms.get(&The::key_operand(name)) else {
                continue;
            };
            let Some(key_name) = key.name() else {
                continue;
            };
            if row.contains(key) {
                continue;
            }
            let variable = The::attribute_variable(name);
            let existing = bounds.iter().position(|(bound, _)| *bound == variable);
            let start = match existing {
                Some(at) => Some(bounds[at].1.clone()),
                None => field.the().kind(),
            };
            let Some(mut attribute) = start else {
                continue;
            };
            let mut bounded = false;
            for bound in relative.iter().filter(|bound| bound.key == key_name) {
                let Some(Value::String(value)) = row.value_of(&bound.other) else {
                    continue;
                };
                let Ok(entry) = CorpusRelation::try_from(format!("{}/{value}", domain.as_str()))
                else {
                    continue;
                };
                let Some(next) = attribute.clone().with_interval(
                    &Value::Symbol(entry),
                    bound.inclusive,
                    bound.lower,
                ) else {
                    continue;
                };
                attribute = next;
                bounded = true;
            }
            if bounded {
                match existing {
                    Some(at) => bounds[at].1 = attribute,
                    None => bounds.push((variable, attribute)),
                }
                added = true;
            }
        }
        added
    }

    /// Whether, with the variables in `bound` bound, a comparison of two
    /// variables can give this read's scan a key range
    /// ([`relative_bounds`](Self::relative_bounds)): a collection field's key
    /// is free and compared with a variable bound before this read. The
    /// planner costs the read as a scan of a range then. The entity may be
    /// bound: a window names its list, and the collection of one list is
    /// what the range narrows. Not when a field is bound, where the read is
    /// a lookup of that value.
    pub(crate) fn takes_relative_bound(
        &self,
        bound: &Environment,
        relative: &[RelativeBound],
    ) -> bool {
        let is_bound = |name: &str| {
            self.terms
                .get(name)
                .is_some_and(|term| term.is_bound(bound))
        };
        if self.predicate.with().iter().any(|(name, _)| is_bound(name)) {
            return false;
        }
        self.predicate.with().iter().any(|(name, field)| {
            matches!(field.the(), The::Collection { .. })
                && self
                    .terms
                    .get(&The::key_operand(name))
                    .and_then(|key| key.name())
                    .is_some_and(|key| {
                        !bound.contains(key)
                            && relative
                                .iter()
                                .any(|range| range.key == key && bound.contains(&range.other))
                    })
        })
    }

    /// Whether a collection field's key is free and compared with a
    /// variable not yet bound in `bound`: read now, this concept scans the
    /// whole collection, where read once that variable is bound it scans the
    /// range ([`takes_relative_bound`](Self::takes_relative_bound)).
    pub(crate) fn awaits_relative_bound(
        &self,
        bound: &Environment,
        relative: &[RelativeBound],
    ) -> bool {
        let is_bound = |name: &str| {
            self.terms
                .get(name)
                .is_some_and(|term| term.is_bound(bound))
        };
        if self.predicate.with().iter().any(|(name, _)| is_bound(name)) {
            return false;
        }
        relative.iter().any(|range| {
            !bound.contains(&range.other)
                && !bound.contains(&range.key)
                && self.compares_key_with(range)
        })
    }

    /// Whether `range` bounds the key of one of this read's collection
    /// fields.
    pub(crate) fn compares_key_with(&self, range: &RelativeBound) -> bool {
        self.predicate.with().iter().any(|(name, field)| {
            matches!(field.the(), The::Collection { .. })
                && self
                    .terms
                    .get(&The::key_operand(name))
                    .and_then(|key| key.name())
                    .is_some_and(|key| key == range.key)
        })
    }

    /// Whether a comparison of the surrounding rule with a constant ranges the
    /// key of a collection this read reads the entries of, and those
    /// entries are free: read now, it reads the range.
    pub(crate) fn takes_key_range(&self, bound: &Environment, proved: &Environment) -> bool {
        let unbound = Match::new();
        let is_bound = |name: &str| {
            self.terms
                .get(name)
                .is_some_and(|term| term.is_bound(bound))
        };
        !self.predicate.with().iter().any(|(name, _)| is_bound(name))
            && self
                .predicate
                .with()
                .iter()
                .any(|(name, field)| self.key_bound(name, field, &unbound, proved).is_some())
    }

    /// The bound that a proved range of the key of the collection field
    /// `name` gives the scan of that collection: the attribute variable of
    /// the scan, with the kind that holds the range.
    ///
    /// An entry of a collection is a fact whose attribute is the domain, a
    /// `/`, and the key. So the attributes of one domain order as their keys
    /// do, and a range of the key is the same range of the attribute, each
    /// bound with the domain before it. The scan then reads the entries in
    /// the range alone, where it read each entry of the domain and left the
    /// comparison to drop the rest.
    ///
    /// The range excludes whole cells, since each key is a cell of its own.
    /// So it cannot change what a pick elects within a cell, and it holds
    /// under every pick. A bound whose attribute cannot be an attribute,
    /// such as one past the length an attribute can have, gives no bound on
    /// its side. The comparison still filters each row, as it does for every
    /// bound here.
    fn key_bound(
        &self,
        name: &str,
        field: &ConceptFieldDescriptor,
        first: &Match,
        proved: &Environment,
    ) -> Option<(String, Kind)> {
        let entries = field.the().kind()?;
        let key = self.terms.get(&The::key_operand(name))?;
        if first.contains(key) || !key.name().is_some_and(|name| proved.contains(name)) {
            return None;
        }
        let attribute = field.the().entries_within(entries, &key.kind()?)?;
        Some((The::attribute_variable(name), attribute))
    }

    /// This query over the concept narrowed to the fields it binds:
    /// an optional field the terms leave out, or bind to an anonymous
    /// variable, is dropped from the predicate. A set-widened read of
    /// a field nobody binds yields every row once whatever the field
    /// holds, so it decides nothing; and when the field is derived by
    /// rules whose bodies read this concept, selecting it would put
    /// the concept on a cycle with those rules through a read the
    /// caller never asked for. Required fields stay: an entity
    /// without one is not an instance. An attribute concept is left
    /// as it is. A dropped field's binding goes with it, and so does a
    /// layer slot's that only dropped fields read in, so the query binds
    /// only fields and slots its concept has.
    pub fn narrowed(self) -> Self {
        self.narrowed_by(&BTreeSet::new())
    }

    /// A name this query binds that its concept does not have: not its
    /// entity, a field, a field's key or a layer a field reads. An
    /// author's misspelled field.
    pub(crate) fn stray(&self) -> Option<&str> {
        self.terms
            .keys()
            .map(String::as_str)
            .find(|name| !self.predicate.binds(name))
    }

    /// [`Self::narrowed`], with an optional field bound to a variable in
    /// `once` dropped too: a variable the rule reads nowhere else binds
    /// nothing, and an optional field bound to it reads present or
    /// absent, so it decides no more than a blank there does.
    pub(crate) fn narrowed_by(mut self, once: &BTreeSet<String>) -> Self {
        if self.predicate.attribute_field().is_some() {
            return self;
        }
        let unbound = |name: &str| match self.terms.get(name) {
            None | Some(Term::Variable { name: None, .. }) => true,
            Some(Term::Variable {
                name: Some(variable),
                ..
            }) => once.contains(&**variable),
            Some(_) => false,
        };
        let dropped: Vec<String> = self
            .predicate
            .with()
            .iter()
            .filter(|(name, field)| field.is_optional() && unbound(name))
            .map(|(name, _)| name.to_string())
            .collect();
        if dropped.is_empty() {
            return self;
        }
        let kept: Vec<(String, ConceptFieldDescriptor)> = self
            .predicate
            .with()
            .iter()
            .filter(|(name, _)| !dropped.iter().any(|field| field == name))
            .map(|(name, field)| (name.to_string(), field.clone()))
            .collect();
        match ConceptDescriptor::try_from(kept) {
            Ok(predicate) => {
                for field in &dropped {
                    self.terms.remove(field);
                }
                // A layer slot only dropped fields read in goes with them:
                // what it is bound to says where a field read nothing reads,
                // and the concept left has no such slot to bind.
                let slots: Vec<String> = self
                    .terms
                    .keys()
                    .filter(|name| self.predicate.binds(name) && !predicate.binds(name))
                    .cloned()
                    .collect();
                for slot in &slots {
                    self.terms.remove(slot);
                }
                ConceptQuery {
                    predicate,
                    terms: self.terms,
                }
            }
            Err(_) => self,
        }
    }

    /// The read of a concept of one field that picks, over a relation
    /// rules derive outside any cycle: the relation's candidates are
    /// gathered as a read of it gathers them, and the pick chooses
    /// among them per entity. The selecting rule that folds the field
    /// answers the same, through a rule and a fold more. Declined, the
    /// rows are handed back for the concept's own rules to answer.
    async fn picked<'a, Env>(
        self,
        selection: Input<'a, Pin<Box<dyn Selection + 'a>>>,
        env: &'a Env,
        descent: Descent<'a>,
    ) -> Result<Picked<'a>, EvaluationError>
    where
        Env: crate::Scope<'a>,
    {
        let identity = self.identity();
        let Some((relation, ranking)) = self.picking() else {
            return Ok(Picked::Declined(selection));
        };
        let rules = Provider::<SelectRules>::execute(env, relation.predicate.clone()).await?;
        if rules.installed().is_empty()
            || rules.recursion().is_some()
            || rules.reducing().next().is_some()
        {
            return Ok(Picked::Declined(selection));
        }
        let rows = Box::pin(relation.relation(
            rules,
            Vec::new(),
            Some(ranking),
            selection,
            env,
            None,
            None,
            descent.clone(),
        ));
        Ok(Picked::Answered(Box::pin(
            Nested::within(descent, identity, rows).admitted(),
        )))
    }

    /// When this query reads a concept of one required field that
    /// picks: the read of the field's relation, every claim of it, with
    /// the caller's terms re-keyed onto the relation's operands, and
    /// the ranking the pick chooses by.
    fn picking(&self) -> Option<(ConceptQuery, Ranking)> {
        let mut fields = self.predicate.with().iter();
        let (name, field) = fields.next()?;
        if fields.next().is_some() || field.is_optional() || field.conforms().is_some() {
            return None;
        }
        let ranking = field.ranking()?;
        let mut terms = Parameters::new();
        for (param, term) in self.terms.iter() {
            let param = if param == name {
                ConceptDescriptor::VALUE.to_string()
            } else {
                param.clone()
            };
            terms.insert(param, term.clone());
        }
        Some((
            ConceptQuery {
                predicate: ConceptDescriptor::of_attribute(field),
                terms,
            },
            ranking,
        ))
    }

    /// This query over the canonical spelling of its concept: an
    /// attribute concept under a field name of the caller's choosing
    /// is the attribute concept, and its rules bind the attribute's
    /// own operand name, so the caller's terms are re-keyed onto it.
    pub(crate) fn canonical(self) -> Self {
        let Some((name, field)) = self.predicate.attribute_field() else {
            return self;
        };
        if name == ConceptDescriptor::VALUE {
            return self;
        }
        let rename = |param: &str| {
            if param == name {
                ConceptDescriptor::VALUE.to_string()
            } else if The::is_key_operand(param, name) {
                entry_key().to_string()
            } else {
                param.to_string()
            }
        };
        // Renamed with what each name holds, a pattern included, so a
        // read that holds one takes its rows apart under the new name.
        let terms = if self.terms.has_shapes() {
            self.terms.rekeyed(rename)
        } else {
            // Terms alone are moved under their names one by one, as
            // they were before a parameter could hold a pattern: every
            // concept read comes through here.
            let mut terms = Parameters::new();
            for (param, term) in self.terms.iter() {
                terms.insert(rename(param), term.clone());
            }
            terms
        };
        ConceptQuery {
            predicate: ConceptDescriptor::of_attribute(field),
            terms,
        }
    }

    /// This query over `target`, the same concept under other field names:
    /// the terms re-keyed onto its names, each field's onto a field of the
    /// same attribute. The query itself where the names are already
    /// `target`'s, or its fields are not the same.
    pub(crate) fn respelled(self, target: &ConceptDescriptor) -> Self {
        let Some(names) = names_onto(&self.predicate, target).filter(|names| !names.is_empty())
        else {
            return self;
        };
        let terms = self
            .terms
            .rekeyed(|param| names.get(param).map_or(param, String::as_str).to_string());
        ConceptQuery {
            predicate: target.clone(),
            terms,
        }
    }
}

/// Whether nothing is stored under any of `attributes`, in any layer
/// the environment reads: each attribute's range is opened and must
/// yield no row. A range estimate would not do, since it reads the
/// committed tree alone and an overlay may hold the fact. The answer
/// per attribute is kept on the query's memo, since the facts do not
/// change within a query and a concept is evaluated many times in one.
async fn stored_absent<'a, Env>(
    attributes: &[CorpusRelation],
    env: &'a Env,
) -> Result<bool, EvaluationError>
where
    Env: crate::Scope<'a>,
{
    for attribute in attributes {
        let key = attribute.to_string().into_bytes();
        let absent = match env.memo().and_then(|memo| memo.stored_absent(&key)) {
            Some(absent) => absent,
            None => {
                let selector = dialog_corpus::Selector::new().the(attribute.clone());
                let mut rows = Provider::<dialog_corpus::Select<'_>>::execute(env, selector)
                    .await
                    .map_err(|error| EvaluationError::Store(error.to_string()))?;
                let absent = rows.next().await.is_none();
                if let Some(memo) = env.memo() {
                    memo.remember_stored_absent(key, absent);
                }
                absent
            }
        };
        if !absent {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Whether the scan of `field`, read through `term`, can take a range that a
/// comparison proved about `term`'s variable: see
/// [`ConceptQuery::bounds`] for why each condition holds.
fn takes_bound(field: &ConceptFieldDescriptor, term: &Term<Any>, proved: &Environment) -> bool {
    !field.is_optional()
        && term.name().is_some_and(|name| proved.contains(name))
        && pushes_interval(term)
        && matches!(field.pick(), None | Some(Selective::Last))
        && !matches!(field.the(), The::Collection { .. })
}

/// The row for `candidate` merged into the caller's `input`, citing the
/// facts the candidate came from; `None` when the caller's bindings
/// disagree with it. `written` is the number written out the read asks for
/// ([`written_out`]): a candidate that met it binds it as it was written.
fn merge_candidate(
    input: &Match,
    terms: &Parameters,
    candidate: Candidate,
    written: Option<&Value>,
    key_operand: &str,
    reads: Option<&Reads>,
) -> Result<Option<Match>, EvaluationError> {
    let mut row = fixpoint::Row::new();
    row.insert("this".to_string(), candidate.this);
    let value = match written {
        Some(_) if !candidate.met => return Ok(None),
        Some(written) => written.clone(),
        None => candidate.value,
    };
    row.insert(ConceptDescriptor::VALUE.to_string(), value);
    if let Some(key) = candidate.key {
        row.insert(key_operand.to_string(), key);
    }
    // The layer a candidate lies in binds the field's layer, stored and
    // deduced alike; whether it was deduced, and the cause it stands on,
    // bind what an attribute read asks of them.
    if let Some(reads) = reads {
        if let Some(slot) = &reads.slot {
            row.insert(
                slot.clone(),
                Value::Entity(candidate.layer.map_or_else(memory_layer, LayerId::entity)),
            );
        }
        if reads.deduced.is_some() {
            row.insert(DEDUCED.to_string(), Value::Boolean(candidate.deduced));
        }
    }
    if reads.is_some_and(|reads| reads.cause) {
        row.insert(CAUSE.to_string(), Value::Bytes(vec![0; 32]));
    }
    let Some(mut merged) = fixpoint::join(input, terms, &row)? else {
        return Ok(None);
    };
    match candidate.source.cited() {
        Source::Owned(source) => merged.adopt_citations(source),
        Source::Shared(rows, index) => merged.adopt_citations(&rows[*index]),
        Source::Folded(layers) => merged.read_from_each(layers),
        Source::Ranked(_) => {}
    }
    merged.read_from(candidate.layer);
    // The value stands as the claim it was elected as, stored or derived,
    // so a fold over the caller's variable ranks it as that claim, as it
    // ranks a value a scan bound: the newer, where the caller's row has
    // the variable from another claim.
    if let (Some(standing), Some(name)) = (
        candidate.standing,
        terms
            .get(ConceptDescriptor::VALUE)
            .and_then(|term| term.shared_name()),
    ) {
        merged.cite_variable_standing(name, standing);
    }
    Ok(Some(merged))
}

/// Rows of a concept read: polled directly when the read is alone (no
/// descent and no rules), or through [`Nested`] on its descent otherwise.
enum Rows<'a, S> {
    Alone(Pin<Box<S>>),
    Nested(Nested<'a, S>),
}

impl<'a, S> Stream for Rows<'a, S>
where
    S: Selection + 'a,
{
    type Item = Result<Match, EvaluationError>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match self.get_mut() {
            Rows::Alone(rows) => rows.as_mut().poll_next(cx),
            Rows::Nested(nested) => Pin::new(nested).poll_next(cx),
        }
    }
}
/// What became of a read of a concept of one field that picks.
enum Picked<'a> {
    /// The relation's candidates answer it: the rows, nested on the
    /// read's descent.
    Answered(Pin<Box<dyn Selection + 'a>>),
    /// The concept's own rules answer it: the input, as it came.
    Declined(Input<'a, Pin<Box<dyn Selection + 'a>>>),
}

/// How [`ConceptQuery::through`] reads what its plan derives.
struct Reading {
    /// The election among an entity's candidates, where the concept
    /// elects one.
    elect: Option<Election>,
    /// Whether the read is set-widened: a row nothing matched is kept,
    /// widened.
    widen: bool,
    /// The type the field declares, each value read through it
    /// ([`read_as`]) where a rule derives the rows; `None` for a plan of
    /// the stored scan alone, which already reads through it.
    declared: Option<Kind>,
    /// Whether a value `declared` reads is left as it was concluded
    /// ([`ConceptNarrowing::stored`]).
    stored: bool,
    /// The declared fields a caller's narrowed variable must read
    /// exactly ([`ConceptNarrowing::exact_fields`]); `None` when it reads
    /// none.
    exact: Option<Arc<ConceptNarrowing>>,
}

/// One value a source offers for an attribute of an entity.
#[derive(Clone)]
struct Candidate {
    /// The entity's merge key, for grouping: for a read that elects
    /// within each layer or kind of fact ([`Asked::elects_apart`]), with
    /// those beside it.
    entity: Vec<u8>,
    this: Value,
    value: Value,
    key: Option<Value>,
    standing: Option<Standing>,
    /// The layer the candidate lies in, `None` for the primary: the id
    /// its standing carries, kept beside it for a candidate that cites
    /// no fact and so has no standing, and four bytes so that a
    /// candidate is no larger for it.
    layer: Option<LayerId>,
    /// Whether a rule deduced it, rather than a write storing it.
    deduced: bool,
    /// Whether it is the number written out that the read asks for, if the
    /// read asks for one ([`written_out`]).
    met: bool,
    /// Whether it holds within every layer, for a read binding each: a
    /// deduction of a body that reads each layer
    /// ([`ConceptRules::unbound`]), which its layer only says where to
    /// answer.
    unbound: bool,
    source: Source,
}

/// How a relation elects by what its candidates hold, as the rules
/// concluding it say ([`Elect`]).
///
/// In a keyed collection each entry is a relation of its own: a rule
/// concluding the entry at a text key speaks for that entry alone, and one
/// concluding entries at a key it binds for every entry.
///
/// Where they name one elector it ranks every candidate the read gathers,
/// whichever rule gave it, every fact stored in the cell included. Where
/// they name several, which a sync brings and the check refuses, each
/// ranks the candidates of its own rules, and the ordinary election picks
/// among those it elects and the candidates of the rules that name none.
#[derive(Default)]
struct Electors {
    /// Each elector named, once, with the entries it is named for.
    named: Vec<(Elect, Entries)>,
    /// The elector each rule a plan holds names, in the plan's order.
    rules: Vec<Option<usize>>,
}

/// The entries of a relation an elector is named for.
#[derive(Default)]
struct Entries {
    /// Every entry: a rule of a relation that is no collection names it,
    /// or one concluding entries at a key it binds.
    every: bool,
    /// The entries at these text keys.
    at: BTreeSet<String>,
}

impl Entries {
    fn hold(&self, key: Option<&Value>) -> bool {
        self.every || matches!(key, Some(Value::String(key)) if self.at.contains(key))
    }
}

impl Electors {
    /// What `rules` say to a read through the types `reads`. A rule whose
    /// body derives values of no type the read reads gives it no
    /// candidate, and its elector does not count: the answer is the one it
    /// would be were the rule skipped by its type (#1308).
    fn of(rules: &ConceptRules, reads: [&Option<Kind>; 2]) -> Self {
        let mut electors = Electors::default();
        if rules
            .installed()
            .iter()
            .all(|rule| rule.write_elect().is_none())
        {
            return electors;
        }
        for rule in rules.planned() {
            let derives = rule
                .conclusion()
                .attribute_field()
                .and_then(|(name, _)| rule.analysis().type_of(name))
                .map(|kind| kind.clone().required().primitive_part());
            let read = derives.is_none_or(|derives| {
                reads.iter().copied().flatten().all(|kind| {
                    disjoint(derives, kind.clone().required().primitive_part()).is_none()
                })
            });
            let at = rule.write_elect().filter(|_| read).map(|elect| {
                let at = match electors.named.iter().position(|(named, _)| named == elect) {
                    Some(at) => at,
                    None => {
                        electors.named.push((elect.clone(), Entries::default()));
                        electors.named.len() - 1
                    }
                };
                let entries = &mut electors.named[at].1;
                match rule.origin().and_then(|origin| origin.key.as_ref()) {
                    Some(Term::Constant(Value::String(key))) => {
                        entries.at.insert(key.clone());
                    }
                    _ => entries.every = true,
                }
                at
            });
            electors.rules.push(at);
        }
        electors
    }

    /// The electors named for the entry at `key`.
    fn over(&self, key: Option<&Value>) -> impl Iterator<Item = usize> {
        self.named
            .iter()
            .enumerate()
            .filter(move |(_, (_, entries))| entries.hold(key))
            .map(|(at, _)| at)
    }

    /// Rank `candidate`, given by the rule at `head` of the plan, or stored
    /// or folded for `None`, by the elector over its entry, if one is.
    ///
    /// In place, and a test alone where no rule names an elector: every row
    /// of every read of a relation comes through here.
    #[inline]
    fn rank(&self, head: Option<usize>, candidate: &mut Candidate) {
        if !self.named.is_empty() {
            self.rank_by_elector(head, candidate);
        }
    }

    #[inline(never)]
    fn rank_by_elector(&self, head: Option<usize>, candidate: &mut Candidate) {
        let mut over = self.over(candidate.key.as_ref());
        let by = match (over.next(), over.next()) {
            (only, None) => only,
            _ => head.and_then(|at| self.rules.get(at).copied().flatten()),
        };
        let Some(by) = by else {
            return;
        };
        let rank = self.named[by].0.rank(&candidate.value);
        let source = mem::replace(&mut candidate.source, Source::Folded(Layers::default()));
        candidate.source = Source::Ranked(Box::new(Ranked { by, rank, source }));
    }

    /// Whether what `a` holds is elected by `elect` over what `b` holds,
    /// each its rank, its value and its standing.
    fn elected(
        elect: &Elect,
        a: (Option<&Value>, &Value, Option<&Standing>),
        b: (Option<&Value>, &Value, Option<&Standing>),
    ) -> bool {
        match elect.order(a.0, b.0) {
            Ordering::Greater => true,
            Ordering::Less => false,
            Ordering::Equal => Cardinality::newer((a.1, a.2), (b.1, b.2)),
        }
    }

    /// Of `candidates`, the ones each elector elects in its cell, and the
    /// ones none ranks, in the order they came.
    fn elect(&self, candidates: Vec<Candidate>) -> Result<Vec<Candidate>, EvaluationError> {
        if self.named.is_empty() {
            return Ok(candidates);
        }
        let mut kept: Vec<Candidate> = Vec::new();
        // Of each elector and cell, where its winner is kept.
        let mut at: HashMap<(usize, Vec<u8>), usize> = HashMap::new();
        for candidate in candidates {
            let Some(ranked) = candidate.source.rank() else {
                kept.push(candidate);
                continue;
            };
            let key = match &candidate.key {
                Some(key) => encode_value(key)?,
                None => Vec::new(),
            };
            match at.entry((ranked.by, cell(&candidate.entity, &key))) {
                hash_map::Entry::Vacant(entry) => {
                    entry.insert(kept.len());
                    kept.push(candidate);
                }
                hash_map::Entry::Occupied(entry) => {
                    let incumbent = &mut kept[*entry.get()];
                    let held = incumbent
                        .source
                        .rank()
                        .and_then(|ranked| ranked.rank.as_ref());
                    if Self::elected(
                        &self.named[ranked.by].0,
                        (
                            ranked.rank.as_ref(),
                            &candidate.value,
                            candidate.standing.as_ref(),
                        ),
                        (held, &incumbent.value, incumbent.standing.as_ref()),
                    ) {
                        *incumbent = candidate;
                    }
                }
            }
        }
        Ok(kept)
    }
}

/// The parameter an attribute read binds whether a fact was deduced to,
/// beside `this` and the value of its attribute concept: no field can
/// be named so.
pub(crate) const DEDUCED: &str = "~deduced";

/// The parameter an attribute read binds a fact's cause to: for a
/// deduced fact, the cause of the newest fact it cites.
pub(crate) const CAUSE: &str = "~cause";

/// What the parameters an attribute read binds, and no field can be
/// named, begin with.
const ASKED: char = '~';

/// The layer a deduced fact lies in: the layer its write spells, and
/// when the write spells none, the one layer it was read from beside the
/// primary (`read`, [`Match::layers`]); the primary when it was read
/// from no other. `None` is the primary.
///
/// A deduction holds only where every fact it cites is visible, so it
/// lies in the layer nearest the reader among them, whichever fact is
/// newer and whichever its value is drawn from. The primary lies beneath
/// every other layer of a stack: a branch read sees the primary alone,
/// and a read through the stack sees it beside its layers. Two other
/// layers (two session layers, a session layer and a channel, a durable
/// layer and either) have no order between them, and a deduction citing
/// both lies in neither: `Err` names the first. A premise under `unless`
/// and a formula cite no fact; a premise that is itself deduced was read
/// from every layer its own deduction was, at any depth, and from the one
/// it was read in.
///
/// This is the supervising session's decision, recorded for the
/// maintainer: it is this function alone. For a read naming a layer it is
/// superseded (taken by agents 2026-12-19, to confirm): the body is
/// evaluated within the layer read ([`DeductiveRule::within_layer`]),
/// and the deduction lies in that layer, so one split across layers
/// answers in none. This function still places a deduction read naming
/// no layer, or `:in _`, and one whose premises each name their own
/// layer, which nothing rewrites.
///
/// A fact read with no layer named cites standings carrying none, and
/// its deduction is given none without consulting the table of layers.
#[inline]
pub(crate) fn deduced_layer(
    spelled: Option<Entity>,
    read: &[LayerId],
) -> Result<Option<LayerId>, LayerId> {
    if let Some(layer) = spelled {
        return Ok(primary_as_none(Some(LayerId::of(&layer))));
    }
    match read {
        [] => Ok(None),
        [layer] => Ok(Some(*layer)),
        [first, ..] => Err(*first),
    }
}

/// [`deduced_layer`] for a candidate of a read: a deduction citing two
/// layers with no order between them lies in no layer a read binding or
/// narrowing the layer (`asks_layer`) could answer truthfully, so it is no
/// candidate of that read (`Err`), which leaves it out and says so
/// ([`unplaced`]). For any other read it lies in the first of them, which
/// nothing reads.
#[inline]
fn candidate_layer(
    spelled: Option<Entity>,
    read: &[LayerId],
    asks_layer: bool,
) -> Result<Option<LayerId>, NoOneLayer> {
    match deduced_layer(spelled, read) {
        Ok(layer) => Ok(layer),
        Err(first) if !asks_layer => Ok(Some(first)),
        Err(_) => Err(NoOneLayer),
    }
}

/// A candidate citing layers with no order between them, for a read that
/// asks for its layer.
struct NoOneLayer;

/// What a read reports of a candidate `read` from these layers, a deduction of `relation`
/// by `rule` that lies in no one layer ([`NoOneLayer`]): every layer it
/// cites, by name, so what is reported does not depend on the order its
/// facts were read in.
#[cold]
fn unplaced(rule: Option<Entity>, relation: String, read: &[LayerId]) -> Unplaced {
    let layers: BTreeSet<Entity> = read.iter().map(|layer| layer.entity()).collect();
    Unplaced {
        rule,
        relation,
        layers: layers.into_iter().collect(),
    }
}

/// `layer`, with the primary as `None`: a read naming its layers names
/// the primary, a read naming none leaves it out.
#[inline]
fn primary_as_none(layer: Option<LayerId>) -> Option<LayerId> {
    layer.filter(|layer| !layer.is_primary())
}

/// `standing`, of a candidate lying in `layer`, says so: set in place,
/// as a standing is kept for every candidate and moving it is its size.
#[inline]
fn lie_in(standing: &mut Option<Standing>, layer: Option<LayerId>) {
    if let Some(standing) = standing {
        standing.layer = layer;
    }
}

/// The layer a head's write spells for the row `row` deduced: its
/// constant, or the value the body bound its variable to.
#[inline]
fn spelled_layer(spelled: Option<&Term<Entity>>, row: &Match) -> Option<Entity> {
    match spelled? {
        Term::Constant(Value::Entity(layer)) => Some(layer.clone()),
        Term::Variable {
            name: Some(name), ..
        } => match row.value_of(name) {
            Some(Value::Entity(layer)) => Some(layer.clone()),
            _ => None,
        },
        _ => None,
    }
}

/// What an attribute concept read asks of its candidates beyond the
/// entity and the value: the layer its field reads, and, for an
/// attribute read, whether a fact was deduced.
struct Reads {
    /// The field's layer: a constant, or the parameter a variable layer
    /// is bound under.
    layer: Option<Term<Entity>>,
    /// The parameter a variable layer is bound under, to bind each
    /// candidate's layer to.
    slot: Option<String>,
    /// The caller's term for that parameter.
    slot_term: Option<Term<Any>>,
    /// Whether the field answers once for each place ([`by_place`]).
    by_place: bool,
    /// The caller's term for whether a fact was deduced.
    deduced: Option<Term<Any>>,
    /// Whether the caller asks for each fact's cause.
    cause: bool,
}

impl Reads {
    /// What `query` asks, or `None` when it asks for neither a layer,
    /// whether a fact was deduced, nor its cause.
    fn of(query: &ConceptQuery) -> Option<Box<Self>> {
        let layer = query
            .predicate
            .attribute_field()
            .and_then(|(_, field)| field.descriptor().layer().cloned());
        // A read by place reads every layer, and asks for none.
        let places = layer.as_ref().is_some_and(by_place);
        let layer = layer.filter(|_| !places);
        let slot = layer
            .as_ref()
            .and_then(|layer| layer.name())
            .filter(|slot| query.terms.get(slot).is_some())
            .map(str::to_string);
        let slot_term = slot
            .as_ref()
            .and_then(|slot| query.terms.get(slot))
            .cloned();
        // Only an attribute read binds a parameter no field can be named
        // (`~`): a concept read has none, and looks up neither.
        let asks = query.terms.keys().any(|name| name.starts_with(ASKED));
        let deduced = asks.then(|| query.terms.get(DEDUCED).cloned()).flatten();
        let cause = asks && query.terms.get(CAUSE).is_some();
        (layer.is_some() || places || deduced.is_some() || cause).then(|| {
            Box::new(Reads {
                layer,
                slot,
                slot_term,
                by_place: places,
                deduced,
                cause,
            })
        })
    }

    /// What this read asks of the candidates for `input`: the caller's
    /// constants, and the variables `input` binds.
    fn asked(&self, input: &Match) -> Asked {
        let bound = |term: &Term<Any>| -> Option<Value> {
            match term {
                Term::Constant(value) => Some(value.clone()),
                Term::Variable {
                    name: Some(name), ..
                } => input.value_of(name).cloned(),
                _ => None,
            }
        };
        let free = |term: &Term<Any>| matches!(term, Term::Variable { name: Some(name), .. } if input.value_of(name).is_none());
        let (named, by_layer) = match (&self.layer, &self.slot_term) {
            (Some(Term::Constant(Value::Entity(layer))), _) => (Some(layer.clone()), false),
            (Some(Term::Variable { .. }), Some(term)) => match bound(term) {
                Some(Value::Entity(layer)) => (Some(layer), false),
                _ => (None, free(term)),
            },
            _ => (None, false),
        };
        let layer = named.as_ref().map(LayerId::of);
        let (deduced, by_deduced) = match &self.deduced {
            Some(term) => match bound(term) {
                Some(Value::Boolean(deduced)) => (Some(deduced), false),
                _ => (None, free(term)),
            },
            None => (None, false),
        };
        Asked {
            layer,
            named,
            by_layer,
            by_place: self.by_place,
            deduced,
            by_deduced,
        }
    }
}

/// The layer the rules of `query`'s concept are evaluated within for a read
/// made by a body evaluated within `outer`, or made by no body: the one it
/// names, each where it binds one, which a body may have bound before it.
pub(crate) fn read_within(query: &ConceptQuery, outer: Option<&Within>) -> Option<Within> {
    let mut input = Match::new();
    if let Some(Within::Layer(layer)) = outer {
        let bound = input.bind(&Term::<Any>::var(LAYER), Value::Entity(layer.clone()));
        debug_assert!(bound.is_ok(), "an empty row binds a variable");
    }
    Reads::of(query)?.asked(&input).within()
}

/// The layer a head's row evaluated within a layer lies in: the layer its
/// members were read in ([`LAYER`]), whatever layer a member naming its
/// own cites. `None` for a row of a rule not so evaluated, or one whose
/// write spells its layer, which [`candidate_layer`] places.
fn within_layer(in_layer: bool, spelled: &Option<Entity>, row: &Match) -> Option<LayerId> {
    match (in_layer, spelled) {
        (true, None) => match row.value_of(LAYER) {
            Some(Value::Entity(layer)) => Some(LayerId::of(layer)),
            _ => None,
        },
        _ => None,
    }
}

/// What a read asks of the candidates for one input row.
struct Asked {
    /// The one layer the read reads.
    layer: Option<LayerId>,
    /// That layer's entity, which a rule evaluated within it reads it by.
    named: Option<Entity>,
    /// Whether the read binds each candidate's layer, and elects within
    /// each layer.
    by_layer: bool,
    /// Whether the read answers what it keeps once for each place it lies
    /// in ([`each_placed`]).
    by_place: bool,
    /// Written facts only (`false`) or deduced facts only (`true`).
    deduced: Option<bool>,
    /// Whether the read binds whether each candidate was deduced, and
    /// elects within each.
    by_deduced: bool,
}

impl Asked {
    /// The layer the rules are evaluated within for this read, `None` where
    /// they are evaluated as they are.
    fn within(&self) -> Option<Within> {
        match &self.named {
            Some(layer) => Some(Within::Layer(layer.clone())),
            None if self.by_place => Some(Within::Places),
            None => self.by_layer.then_some(Within::Each),
        }
    }

    /// What a read asking for no layer and no kind of fact asks: every
    /// candidate, elected by its cell alone.
    const NOTHING: Asked = Asked {
        layer: None,
        named: None,
        by_layer: false,
        by_place: false,
        deduced: None,
        by_deduced: false,
    };

    /// Whether `candidate` is one this read asks for. A stored candidate
    /// was read by a scan of the layer the read names, so only a deduced
    /// one is narrowed to it here.
    fn admits(&self, candidate: &Candidate) -> bool {
        let layer = match self.layer {
            Some(layer) if candidate.deduced => match candidate.layer {
                Some(lies) => lies == layer,
                None => layer.is_primary(),
            },
            _ => true,
        };
        layer
            && self
                .deduced
                .is_none_or(|deduced| deduced == candidate.deduced)
    }

    /// Whether the read elects within each layer or each kind of fact,
    /// beside each cell.
    fn elects_apart(&self) -> bool {
        self.by_layer || self.by_deduced
    }

    /// What `candidate` is elected within beside its cell, for a read
    /// that [elects apart](Self::elects_apart).
    fn apart(&self, candidate: &Candidate) -> Vec<u8> {
        let mut apart = Vec::new();
        if self.by_layer {
            // The primary as zero, which no other layer's id is.
            let layer = candidate
                .layer
                .filter(|layer| !layer.is_primary())
                .map_or(0, LayerId::get);
            apart.extend_from_slice(&layer.to_be_bytes());
        }
        if self.by_deduced {
            apart.push(u8::from(candidate.deduced));
        }
        apart
    }
}

/// An election within each layer among candidates some of which hold
/// within every one: how a read binding the layer elects where a body
/// reads every layer (`:in _`).
struct Among<'a, F> {
    asked: &'a Asked,
    /// What one election keeps of its candidates.
    chosen: &'a F,
}

impl<F> Among<'_, F>
where
    F: Fn(Vec<Candidate>) -> Result<Vec<Candidate>, EvaluationError>,
{
    /// The candidates answered, each in the layer it lies in, and what is
    /// said of those that lie in none (`nowhere`).
    ///
    /// What holds within every layer competes in each, so a layer's
    /// answer is the one a read naming the layer elects. It is answered
    /// once, in the layer it lies in: a layer another layer's deduction
    /// wins answers nothing for the cell. One that wins and lies in no
    /// layer is left out, and nothing it beat answers in its place; it is
    /// said where no other deduction of its value is answered in a layer.
    fn elect(
        &self,
        candidates: Vec<Candidate>,
        nowhere: Vec<(Candidate, Unplaced)>,
    ) -> Result<(Vec<Candidate>, BTreeSet<Unplaced>), EvaluationError> {
        #[derive(Default)]
        struct Cell {
            placed: Vec<Candidate>,
            nowhere: Vec<(Candidate, Unplaced)>,
        }
        let keyed = |mut candidate: Candidate| {
            if self.asked.by_deduced {
                candidate.entity = cell(&candidate.entity, &[u8::from(candidate.deduced)]);
            }
            candidate
        };
        let mut cells: BTreeMap<Vec<u8>, Cell> = BTreeMap::new();
        for candidate in candidates {
            let candidate = keyed(candidate);
            let cell = cells.entry(candidate.entity.clone()).or_default();
            cell.placed.push(candidate);
        }
        for (candidate, unplaced) in nowhere {
            let candidate = keyed(candidate);
            let cell = cells.entry(candidate.entity.clone()).or_default();
            cell.nowhere.push((candidate, unplaced));
        }
        let mut survivors = Vec::new();
        let mut unanswered = BTreeSet::new();
        for Cell { placed, nowhere } in cells.into_values() {
            let everywhere: Vec<Candidate> = placed
                .iter()
                .filter(|candidate| candidate.unbound)
                .chain(nowhere.iter().map(|(candidate, _)| candidate))
                .cloned()
                .collect();
            let mut layers: Vec<Option<LayerId>> = Vec::new();
            for candidate in &placed {
                if !layers.contains(&candidate.layer) {
                    layers.push(candidate.layer);
                }
            }
            let mut answers = Vec::new();
            for layer in layers {
                let within = |candidate: &&Candidate| candidate.layer == layer;
                let bound = placed.iter().filter(within).filter(|each| !each.unbound);
                let won = self.won(bound.cloned().chain(everywhere.iter().cloned()).collect())?;
                let mut answered = Vec::new();
                for candidate in placed.iter().filter(within) {
                    if won.contains(&distinct(candidate)?) {
                        answered.push(candidate.clone());
                    }
                }
                answers.extend((self.chosen)(answered)?);
            }
            if !nowhere.is_empty() {
                let won = self.won(everywhere)?;
                let placed: HashSet<Vec<u8>> =
                    answers.iter().map(distinct).collect::<Result<_, _>>()?;
                for (candidate, unplaced) in nowhere {
                    let value = distinct(&candidate)?;
                    if won.contains(&value) && !placed.contains(&value) {
                        unanswered.insert(unplaced);
                    }
                }
            }
            survivors.append(&mut answers);
        }
        Ok((survivors, unanswered))
    }

    /// The values an election among `candidates` keeps, each with its key.
    fn won(&self, candidates: Vec<Candidate>) -> Result<HashSet<Vec<u8>>, EvaluationError> {
        (self.chosen)(candidates)?.iter().map(distinct).collect()
    }
}

/// What tells `candidate`'s fact apart within its cell: its value, and a
/// keyed collection's key.
fn distinct(candidate: &Candidate) -> Result<Vec<u8>, EvaluationError> {
    let key = match &candidate.key {
        Some(key) => encode_value(key)?,
        None => Vec::new(),
    };
    Ok(cell(&encode_value(&candidate.value)?, &key))
}

/// A read whose rows keep each number as it is stored or concluded, elected
/// as the field's type reads it. Its terms name no type, which would read the
/// number: this is the one its candidates are read through ([`lens`]).
struct Kept(Option<Kind>);

/// A row a reducing rule folded.
struct Folded {
    /// The row, standing as the input a selective fold chose and read from
    /// the layers that input was.
    answer: fixpoint::Answer,
    /// The rule, for what a read reports of the row.
    rule: Option<Entity>,
}

impl Folded {
    /// `answers`, folded by `rule`.
    fn by(
        rule: &DeductiveRule,
        answers: Vec<fixpoint::Answer>,
    ) -> impl Iterator<Item = Self> + use<> {
        let rule = rule.source_identity();
        answers.into_iter().map(move |answer| Folded {
            answer,
            rule: rule.clone(),
        })
    }
}

/// What one conjunction of a relation's plan finds for an input.
enum Alternative {
    /// Nothing, as its head concludes an entry at another key.
    Another,
    /// The remembered rows of a rule's body.
    Shared(Arc<Vec<Match>>),
    /// The rows a body gave for this input alone.
    Owned(Vec<Match>),
}

/// The entity a rule's body is evaluated for where `entity` is asked for. A
/// head whose entity is a constant reads the free run, and keeps the rows of
/// the entity asked for.
fn seeded_by<'a>(recall: &Recall, entity: Option<&'a Value>) -> Option<&'a Value> {
    entity.filter(|_| recall.entity.name().is_some())
}

/// Where a candidate's citations live.
#[derive(Clone)]
enum Source {
    /// A row the stored scan or an attribute-headed rule built in scope.
    Owned(Match),
    /// A row of a source rule's remembered body, by index.
    Shared(Arc<Vec<Match>>, usize),
    /// A fold's row, which cites nothing: the layers the input it chose
    /// was read from.
    Folded(Layers),
    /// Any of these, of a candidate an elector ranks ([`Electors`]). In a
    /// box, so that a candidate is no larger where none does.
    Ranked(Box<Ranked>),
}

/// What an elector ranks a candidate by.
#[derive(Clone)]
struct Ranked {
    /// The elector, by its place in [`Electors::named`].
    by: usize,
    /// The rank, taken before the reader's type rounds the value: `None`
    /// for a record without the member, which ranks below every other.
    rank: Option<Value>,
    /// Where the candidate's citations live.
    source: Source,
}

impl Source {
    /// Where the citations live, whatever ranks the candidate.
    fn cited(&self) -> &Source {
        match self {
            Source::Ranked(ranked) => ranked.source.cited(),
            source => source,
        }
    }

    /// What an elector ranks the candidate by, where one does.
    fn rank(&self) -> Option<&Ranked> {
        match self {
            Source::Ranked(ranked) => Some(ranked),
            _ => None,
        }
    }
}

/// How an attribute concept read elects: under the field's
/// cardinality, the newest candidate of each entity under one, every
/// distinct value under many. The newest is decided by the order every
/// cardinality-one read and write shares ([`Cardinality::newer`]).
#[derive(Clone, Debug)]
pub struct Election {
    cardinality: Cardinality,
}

/// The candidates of `through`, grouped by caller and entity: each
/// group's entries carry the result and the caller it answers.
type Groups = BTreeMap<(usize, Vec<u8>), Vec<Entry<Carried>>>;

/// A result under election, the caller it answers and, where the caller asks
/// for a number written out, that number and whether the result meets it.
/// Boxed, so that an entry of any other read holds a pointer's room for it.
type Carried = (Match, Arc<Match>, Option<Box<(Value, bool)>>);

/// One candidate under election: its standing and value, the key that
/// makes it a distinct fact when the relation is a keyed collection,
/// and whatever the caller keeps of it.
struct Entry<T> {
    standing: Option<Standing>,
    /// What the election compares: under one, the number as it is stored or
    /// concluded, whatever the field's type reads it as, as a scan of stored
    /// claims compares them.
    value: Value,
    identity: Vec<u8>,
    carrier: T,
}

impl<T> Entry<T> {
    /// What the entry carries, and its standing.
    fn derived(&self) -> (&T, Option<&Standing>) {
        (&self.carrier, self.standing.as_ref())
    }
}

/// What an election keeps a candidate by, which says the layers it was
/// read from: those of its row, and the one it lies in where the read
/// placed it in one, which may be one of them.
trait Derived {
    fn layers_read(&self) -> Layers;
}

impl Derived for Candidate {
    fn layers_read(&self) -> Layers {
        let mut layers = match self.source.cited() {
            Source::Owned(row) => row.layers(),
            Source::Shared(rows, index) => rows[*index].layers(),
            Source::Folded(layers) => layers.clone(),
            Source::Ranked(_) => Layers::default(),
        };
        layers.add(self.layer);
        layers
    }
}

impl Derived for Carried {
    fn layers_read(&self) -> Layers {
        self.0.layers()
    }
}

impl Derived for fixpoint::Answer {
    fn layers_read(&self) -> Layers {
        self.layers.clone()
    }
}

/// Whether `candidate` is kept over `incumbent`, two derivations of one
/// value: the one of the greater standing, then by the layers they were
/// read from ([`Layers::preference`]). What came first never decides.
fn derives_over<T: Derived>(
    candidate: (&T, Option<&Standing>),
    incumbent: (&T, Option<&Standing>),
) -> bool {
    candidate
        .1
        .cmp(&incumbent.1)
        .then_with(|| {
            let layers = candidate.0.layers_read();
            layers.preference(&incumbent.0.layers_read())
        })
        .is_gt()
}

/// What an election leaves of one entity's candidates: one under
/// cardinality one, every distinct value under many.
struct Resolved<T>(Vec<T>);

impl Election {
    /// The election a concept field declares.
    pub(crate) fn of(field: &ConceptFieldDescriptor) -> Self {
        Election::plain(field.cardinality())
    }

    /// An election under `cardinality`.
    fn plain(cardinality: Cardinality) -> Self {
        Election { cardinality }
    }

    /// Whether the election keeps one candidate of each entity.
    fn elects(&self) -> bool {
        self.cardinality == Cardinality::One
    }

    /// Resolve one entity's candidates. Under many every distinct value
    /// is kept, a keyed collection every distinct (value, key) pair;
    /// under one the newest. A value derived in several ways is kept as
    /// one of them ([`derives_over`]).
    fn resolve<T: Derived>(&self, entries: Vec<Entry<T>>) -> Result<Resolved<T>, EvaluationError> {
        if !self.elects() {
            let mut seen: HashMap<Vec<u8>, usize> = HashMap::new();
            let mut chosen: Vec<Entry<T>> = Vec::new();
            for entry in entries {
                let distinct = [encode_value(&entry.value)?, entry.identity.clone()].concat();
                match seen.entry(distinct) {
                    hash_map::Entry::Vacant(first) => {
                        first.insert(chosen.len());
                        chosen.push(entry);
                    }
                    hash_map::Entry::Occupied(held) => {
                        let held = &mut chosen[*held.get()];
                        if derives_over(entry.derived(), held.derived()) {
                            *held = entry;
                        }
                    }
                }
            }
            return Ok(Resolved(
                chosen.into_iter().map(|entry| entry.carrier).collect(),
            ));
        }
        let mut best: Option<Entry<T>> = None;
        for entry in entries {
            best = Some(match best {
                Some(incumbent)
                    if !Cardinality::newer(
                        (&entry.value, entry.standing.as_ref()),
                        (&incumbent.value, incumbent.standing.as_ref()),
                    ) && !(entry.value == incumbent.value
                        && derives_over(entry.derived(), incumbent.derived())) =>
                {
                    incumbent
                }
                _ => entry,
            });
        }
        Ok(Resolved(
            best.into_iter().map(|entry| entry.carrier).collect(),
        ))
    }
}

/// Whether `result` agrees with what the caller bound or fixed for
/// `operands`: a constant term must equal the result's value, a
/// variable the caller bound must too, and an unbound one agrees with
/// anything.
fn agrees(
    result: &Match,
    caller: &Match,
    terms: &Parameters,
    operands: &[&str],
) -> Result<bool, EvaluationError> {
    for name in operands {
        let Some(term) = terms.get(name) else {
            continue;
        };
        let Some(Binding::Present(actual)) = result.get(name) else {
            continue;
        };
        let asked = match term {
            Term::Constant(value) => Some(matching::Asked::Written(value)),
            Term::Variable {
                name: Some(variable),
                ..
            } => match caller.get(variable) {
                Some(Binding::Present(value)) if caller.written(variable) => {
                    Some(matching::Asked::Written(value))
                }
                Some(Binding::Present(value)) => Some(matching::Asked::Bound(value, None)),
                _ => None,
            },
            _ => None,
        };
        if asked.is_some_and(|asked| !asked.met_by(actual)) {
            return Ok(false);
        }
    }
    Ok(true)
}

impl Election {
    /// The candidates `rows` a recursive component holds of an attribute
    /// concept, ranked by which rewrote which, and elected
    /// ([`elect_rows`](Self::elect_rows)).
    fn elect_component(
        &self,
        mut rows: Vec<fixpoint::Answer>,
        field: &str,
    ) -> Result<Vec<fixpoint::Answer>, EvaluationError> {
        fixpoint::rank_successions(&mut rows, field);
        self.elect_rows(rows, field)
    }

    /// The rows a recursive component yields, elected per cell (the
    /// entity, and a keyed collection's key) under this cardinality at the
    /// component's exit. The rows are keyed by the
    /// query's field name, `field`, as the fixpoint projects them.
    fn elect_rows(
        &self,
        rows: Vec<fixpoint::Answer>,
        field: &str,
    ) -> Result<Vec<fixpoint::Answer>, EvaluationError> {
        let key_operand = The::key_operand(field);
        let mut order: Vec<Vec<u8>> = Vec::new();
        let mut groups: HashMap<Vec<u8>, Vec<Entry<fixpoint::Answer>>> = HashMap::new();
        for answer in rows {
            let row = &answer.row;
            let (Some(this), Some(value)) = (row.get("this"), row.get(field)) else {
                continue;
            };
            // The number stored or concluded, where the row reads as another.
            let held = answer.held.as_ref().and_then(|held| held.get(field));
            let value = held.unwrap_or(value).clone();
            let identity = match row.get(&key_operand) {
                Some(key) => encode_value(key)?,
                None => Vec::new(),
            };
            // Per cell: the entity, and a keyed collection's key.
            let key = cell(&entity_key(this)?, &identity);
            if !groups.contains_key(&key) {
                order.push(key.clone());
            }
            let entry = Entry {
                standing: answer.standing.clone(),
                value,
                identity,
                carrier: answer,
            };
            groups.entry(key).or_default().push(entry);
        }
        let mut elected = Vec::new();
        for key in order {
            let entries = groups.remove(&key).unwrap_or_default();
            elected.extend(self.resolve(entries)?.0);
        }
        Ok(elected)
    }
}

/// The candidate each entity's pick chooses among all of its
/// candidates, in the order the entities were first seen. Where they hold
/// their numbers as stored, `declared` is the type that reads them to be
/// ranked.
fn pick(candidates: Vec<Candidate>, ranking: &Ranking, declared: Option<&Kind>) -> Vec<Candidate> {
    // Where each entity's candidate lies among `candidates`, in the order
    // the entities were first seen. An entity is hashed once a candidate,
    // read where the candidate holds it, and the table has room for every
    // one from the start: growing it would hash each of them again.
    let mut picked: Vec<usize> = Vec::new();
    let mut at: HashMap<&[u8], usize> = HashMap::with_capacity(candidates.len());
    for (index, candidate) in candidates.iter().enumerate() {
        match at.entry(&candidate.entity) {
            hash_map::Entry::Occupied(slot) => {
                let held = &mut picked[*slot.get()];
                let incumbent = &candidates[*held];
                if ranking.aggregate.prefers_as(
                    &ranking.listed,
                    declared,
                    (&candidate.value, candidate.standing.as_ref()),
                    (&incumbent.value, incumbent.standing.as_ref()),
                ) || (candidate.value == incumbent.value
                    && derives_over(
                        (candidate, candidate.standing.as_ref()),
                        (incumbent, incumbent.standing.as_ref()),
                    ))
                {
                    *held = index;
                }
            }
            hash_map::Entry::Vacant(slot) => {
                slot.insert(picked.len());
                picked.push(index);
            }
        }
    }
    drop(at);
    let mut candidates: Vec<Option<Candidate>> = candidates.into_iter().map(Some).collect();
    let mut chosen = Vec::with_capacity(picked.len());
    chosen.extend(
        picked
            .into_iter()
            .filter_map(|index| candidates[index].take()),
    );
    chosen
}

/// What `elected` keeps of `candidates`, once for each place it lies in: a
/// value deduced in several ways, once for each layer one of them was read
/// from, and once for those read from several, which lie in no one layer.
/// The election itself is across them all.
fn each_placed(
    candidates: Vec<Candidate>,
    elected: &impl Fn(Vec<Candidate>) -> Result<Vec<Candidate>, EvaluationError>,
) -> Result<Vec<Candidate>, EvaluationError> {
    if candidates.len() < 2 {
        return elected(candidates);
    }
    let fact = |candidate: &Candidate| -> Result<Vec<u8>, EvaluationError> {
        Ok(cell(&candidate.entity, &distinct(candidate)?))
    };
    let mut won: HashMap<Vec<u8>, Vec<usize>> = HashMap::new();
    for candidate in elected(candidates.clone())? {
        won.insert(fact(&candidate)?, Vec::new());
    }
    let mut kept: Vec<Candidate> = Vec::new();
    for candidate in candidates {
        let Some(places) = won.get_mut(&fact(&candidate)?) else {
            continue;
        };
        let layers = candidate.layers_read();
        match places
            .iter()
            .find(|at| kept[**at].layers_read().lie_with(&layers))
        {
            Some(&at) => {
                let held = &kept[at];
                if derives_over(
                    (&candidate, candidate.standing.as_ref()),
                    (held, held.standing.as_ref()),
                ) {
                    kept[at] = candidate;
                }
            }
            None => {
                places.push(kept.len());
                kept.push(candidate);
            }
        }
    }
    Ok(kept)
}

/// The row of each entity `ranking` prefers, as [`pick`] picks among the
/// candidates of a relation on no cycle: each by the number it holds, which
/// `declared` reads to rank it.
fn pick_rows(
    rows: Vec<fixpoint::Answer>,
    ranking: &Ranking,
    declared: Option<&Kind>,
) -> Vec<fixpoint::Answer> {
    fn held(answer: &fixpoint::Answer) -> Option<&Value> {
        let row = answer.held.as_deref().unwrap_or(&answer.row);
        row.get(ConceptDescriptor::VALUE)
    }
    let mut picked: Vec<fixpoint::Answer> = Vec::new();
    let mut at: HashMap<Vec<u8>, usize> = HashMap::new();
    for answer in rows {
        let (Some(this), Some(value)) = (answer.row.get("this"), held(&answer)) else {
            continue;
        };
        match at.entry(this.identity_key()) {
            hash_map::Entry::Occupied(slot) => {
                let incumbent = &picked[*slot.get()];
                if held(incumbent).is_none_or(|best| {
                    ranking.aggregate.prefers_as(
                        &ranking.listed,
                        declared,
                        (value, answer.standing.as_ref()),
                        (best, incumbent.standing.as_ref()),
                    )
                }) {
                    picked[*slot.get()] = answer;
                }
            }
            hash_map::Entry::Vacant(slot) => {
                slot.insert(picked.len());
                picked.push(answer);
            }
        }
    }
    picked
}

/// The candidates that survive the attribute's election under the
/// field's cardinality: one per entity under one, every distinct value
/// per entity under many.
///
/// Under one the candidates hold their numbers as stored, and are elected
/// by them, on a cycle of rules and off it alike. Under many nothing is
/// elected: each number a candidate holds is a distinct one.
fn elect(
    candidates: Vec<Candidate>,
    election: &Election,
) -> Result<Vec<Candidate>, EvaluationError> {
    if candidates.len() <= 1 {
        return Ok(candidates);
    }
    let mut order: Vec<Vec<u8>> = Vec::new();
    let mut groups: HashMap<Vec<u8>, Vec<Entry<Candidate>>> = HashMap::new();
    for candidate in candidates {
        let identity = match &candidate.key {
            Some(key) => encode_value(key)?,
            None => Vec::new(),
        };
        // A keyed collection's cell is its entity and its key: each key
        // is a relation of its own, elected on its own, as a stored read
        // of the cell elects it.
        let key = cell(&candidate.entity, &identity);
        if !groups.contains_key(&key) {
            order.push(key.clone());
        }
        groups.entry(key).or_default().push(Entry {
            standing: candidate.standing.clone(),
            value: candidate.value.clone(),
            identity,
            carrier: candidate,
        });
    }
    let mut survivors = Vec::new();
    for key in order {
        let entries = groups.remove(&key).unwrap_or_default();
        survivors.extend(election.resolve(entries)?.0);
    }
    Ok(survivors)
}

/// What an election groups candidates by: the entity, and for a keyed
/// collection the key too, so each cell is elected on its own. The
/// entity's encoding and the key's are kept apart by their lengths.
fn cell(entity: &[u8], key: &[u8]) -> Vec<u8> {
    if key.is_empty() {
        return entity.to_vec();
    }
    let mut cell = Vec::with_capacity(8 + entity.len() + key.len());
    cell.extend_from_slice(&(entity.len() as u64).to_be_bytes());
    cell.extend_from_slice(entity);
    cell.extend_from_slice(key);
    cell
}

/// `input` extended with the query's value bound `Absent`: the row a
/// set-widened read yields where nothing matched. `None` where `input`
/// holds a value there: one no fact matches is a mismatch, not absence.
fn widened(input: &Match, terms: &Parameters) -> Result<Option<Match>, EvaluationError> {
    let mut widened = input.clone();
    if let Some(term) = terms.get(ConceptDescriptor::VALUE) {
        if widened.is_present(term) {
            return Ok(None);
        }
        widened.bind_absent(term)?;
    }
    Ok(Some(widened))
}

/// The text key of the entry `answer` is a row of.
fn entry_named(answer: &fixpoint::Answer) -> Option<&str> {
    match answer.row.get(entry_key()) {
        Some(Value::String(key)) => Some(key),
        _ => None,
    }
}

/// The bytes an election tells values apart by: one key per value, the
/// natural 3 and the float 3.0 included (see [`Value::identity_key`]).
fn encode_value(value: &Value) -> Result<Vec<u8>, EvaluationError> {
    Ok(value.identity_key())
}

/// The bytes an election groups an entity under: the entity's own,
/// without encoding, when the value is one.
fn entity_key(value: &Value) -> Result<Vec<u8>, EvaluationError> {
    match value {
        Value::Entity(entity) => Ok(entity.to_string().into_bytes()),
        other => encode_value(other),
    }
}

/// Evaluate one reducing rule to its folded conclusion rows: the
/// body plans and evaluates at *empty* scope (the fold must see the
/// full relation, never a caller-restricted slice), the [`Reduce`]
/// fold groups by the non-reduced head fields and computes each
/// entry, and every folded match projects to a conclusion row for
/// the caller join. Recomputed per query — incremental maintenance
/// is milestone A5.
///
/// [`Reduce`]: crate::reduce::Reduce
async fn reduce_rows<'a, Env>(
    rule: &DeductiveRule,
    terms: &Parameters,
    env: &'a Env,
    descent: &Descent<'a>,
    own: bool,
) -> Result<Vec<fixpoint::Answer>, EvaluationError>
where
    Env: crate::Scope<'a>,
{
    let reducer = rule
        .reducer()
        .expect("only rules with a reduce clause reach reduce_rows");
    // The concept's own rule is read as its facts are stored, where a type
    // reads several numbers as one, and through its types once folded.
    let held = own && fixpoint::reads_several(rule.conclusion());
    // The groups the query names: a constant for the entity or for a
    // head field the rule does not reduce is part of every wanted
    // group's key, so the body is evaluated with it bound and only
    // those groups are read. A constant for a reduced field restricts
    // nothing here: it is compared with the fold's result, by the join.
    let mut seed = Match::new();
    for group in &reducer.groups {
        if let Some(Term::Constant(value)) = terms.get(group) {
            if held && value.data_type().is_number() {
                seed.bind_written([(group.as_str().into(), value.clone())]);
            } else {
                seed.bind(&Term::var(group.as_str()), value.clone())?;
            }
        }
    }
    let mut plan = rule.plan(&seed.environment());
    if held {
        plan = plan.reading_stored();
    }
    let body = plan.evaluate_within(seed.seed(), env, descent.clone());
    let folded = match held {
        true => {
            let declared = fixpoint::declared(rule.conclusion());
            reducer.fold_held(body, declared).await?
        }
        false => reducer.fold(body).await?,
    };
    // A folded row cites a standing only for a field a selective fold
    // bound, from the fact it chose.
    let chosen = |matched: &Match| {
        rule.reduce()
            .iter()
            .filter_map(|entry| matched.standing_of(&entry.field))
            .max()
    };
    let answers = folded
        .iter()
        .filter_map(|matched| {
            let row = fixpoint::project_complete(rule.conclusion(), matched)?;
            Some(fixpoint::Answer {
                layers: matched.layers(),
                ..fixpoint::Answer::new(row, chosen(matched))
            })
        })
        .collect();
    Ok(match held {
        true => {
            let mut answers = fixpoint::read_out(answers, rule.conclusion());
            fixpoint::mark_repeats(&mut answers);
            answers
        }
        false => answers,
    })
}

impl Display for ConceptQuery {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} {{", self.predicate.this())?;
        for (name, term) in self.terms.iter() {
            write!(f, "{}: {},", name, term)?;
        }

        write!(f, "}}")
    }
}

/// The operand a read of a keyed collection's attribute concept binds
/// the entry's key to.
fn entry_key() -> &'static str {
    static KEY: LazyLock<String> = LazyLock::new(|| The::key_operand(ConceptDescriptor::VALUE));
    KEY.as_str()
}

#[cfg(test)]
mod tests {
    use crate::premise::reading;
    use crate::query::Application as _;
    mod picking {
        #[cfg(target_arch = "wasm32")]
        wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

        use super::super::{Candidate, Source, pick};
        use crate::selective::{Ranking, Selective};
        use crate::{Match, Value};

        fn candidate((entity, value): (&str, u128)) -> Candidate {
            Candidate {
                entity: entity.as_bytes().to_vec(),
                this: Value::String(entity.into()),
                value: Value::UnsignedInt(value),
                key: None,
                standing: None,
                layer: None,
                deduced: false,
                met: false,
                unbound: false,
                source: Source::Owned(Match::new()),
            }
        }

        /// One candidate for each entity, in the order the entities were
        /// first seen, whichever of its candidates is picked and wherever
        /// the others stand among them.
        #[dialog_common::test]
        fn it_picks_one_of_each_entity_in_the_order_first_seen() {
            let candidates = [("a", 1), ("b", 5), ("a", 3), ("c", 2), ("b", 4), ("a", 2)];
            for (aggregate, expected) in [
                (Selective::Max, [("a", 3), ("b", 5), ("c", 2)]),
                (Selective::Min, [("a", 1), ("b", 4), ("c", 2)]),
            ] {
                let picked = pick(
                    candidates.map(candidate).to_vec(),
                    &Ranking::new(aggregate, Vec::new()),
                    None,
                );
                let picked: Vec<_> = picked
                    .into_iter()
                    .map(|candidate| (candidate.entity, candidate.value))
                    .collect();
                let expected = expected
                    .map(|(entity, value)| (entity.as_bytes().to_vec(), Value::UnsignedInt(value)));
                assert_eq!(picked, expected, "{aggregate:?}");
            }
        }
    }
    mod entry_form {
        #[cfg(target_arch = "wasm32")]
        wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

        use crate::attribute::{AttributeDescriptor, Keyed, The};
        use crate::concept::descriptor::ConceptFieldDescriptor;
        use crate::{Cardinality, ConceptDescriptor, ConceptQuery, Term, Type};
        use dialog_corpus::Symbol;
        use std::str::FromStr;

        fn ordered() -> ConceptDescriptor {
            ConceptDescriptor::try_from(vec![(
                "member".to_owned(),
                ConceptFieldDescriptor::required(AttributeDescriptor::over(
                    The::collection(
                        Symbol::from_str("todo.list").expect("a valid domain"),
                        Keyed::Sequence,
                    ),
                    "members",
                    Cardinality::Many,
                    Some(Type::String),
                )),
            )])
            .expect("a collection field builds a concept")
        }

        /// `member: {the: ?key, is: ?member}` on the wire is the two
        /// operands `member/key` and `member` in the query, and
        /// writes back as the entry.
        #[dialog_common::test]
        fn it_reads_and_writes_a_collection_entry() {
            let wire = serde_json::json!({
                "assert": ordered(),
                "where": {
                    "this": {"?": {"name": "list"}},
                    "member": {"the": {"?": {"name": "key"}}, "is": {"?": {"name": "member"}}}
                }
            });
            let query: ConceptQuery = serde_json::from_value(wire.clone()).expect("parses");
            assert_eq!(query.terms.get("member/key"), Some(&Term::var("key")));
            assert_eq!(query.terms.get("member"), Some(&Term::var("member")));
            assert_eq!(query.terms.get("this"), Some(&Term::var("list")));

            let written = serde_json::to_value(&query).expect("serializes");
            assert_eq!(
                written["where"], wire["where"],
                "the entry form round-trips"
            );
        }

        /// A literal key is a constant `the`; a bare term under a
        /// collection field binds every entry with the key blank, and
        /// the operand form is accepted on the way in.
        #[dialog_common::test]
        fn it_accepts_literal_bare_and_operand_forms() {
            let literal: ConceptQuery = serde_json::from_value(serde_json::json!({
                "assert": ordered(),
                "where": {"member": {"the": "N5", "is": {"?": {"name": "m"}}}}
            }))
            .expect("parses");
            assert_eq!(
                literal.terms.get("member/key"),
                Some(&Term::constant("N5".to_string()))
            );

            let bare: ConceptQuery = serde_json::from_value(serde_json::json!({
                "assert": ordered(),
                "where": {"member": {"?": {"name": "m"}}}
            }))
            .expect("parses");
            assert_eq!(bare.terms.get("member"), Some(&Term::var("m")));
            assert!(bare.terms.get("member/key").is_none());
            let written = serde_json::to_value(&bare).expect("serializes");
            assert_eq!(
                written["where"]["member"],
                serde_json::json!({"is": {"?": {"name": "m"}}}),
                "a bare value writes as an entry with no key"
            );

            let operands: ConceptQuery = serde_json::from_value(serde_json::json!({
                "assert": ordered(),
                "where": {
                    "member": {"?": {"name": "m"}},
                    "member/key": {"?": {"name": "k"}}
                }
            }))
            .expect("parses");
            assert_eq!(operands.terms.get("member/key"), Some(&Term::var("k")));
        }

        /// An entry whose key and value are both blank writes as `{}`,
        /// neither half said, and reads back as that entry, not as a
        /// constant.
        #[dialog_common::test]
        fn it_reads_back_an_entry_whose_key_and_value_are_blank() {
            let query: ConceptQuery = serde_json::from_value(serde_json::json!({
                "assert": ordered(),
                "where": {
                    "this": {"?": {"name": "list"}},
                    "member": {"?": {}},
                    "member/key": {"?": {}}
                }
            }))
            .expect("parses");
            let written = serde_json::to_value(&query).expect("serializes");
            assert_eq!(written["where"]["member"], serde_json::json!({}));
            assert_eq!(
                serde_json::from_value::<ConceptQuery>(written).map_err(|e| e.to_string()),
                Ok(query.clone())
            );

            let bytes = serde_ipld_dagcbor::to_vec(&query).expect("encodes");
            assert_eq!(
                serde_ipld_dagcbor::from_slice::<ConceptQuery>(&bytes).map_err(|e| e.to_string()),
                Ok(query)
            );
        }
    }

    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::*;
    use crate::Binding;
    use crate::attribute::query::AttributeQuery;
    use crate::concept::descriptor::ConceptDescriptor;
    use crate::error::{AnalyzerError, TypeError};
    use crate::the;
    use crate::types::Any;
    use std::collections::{BTreeSet, HashSet};

    use crate::session::RuleRegistry;
    use crate::source::test::TestEnv;
    use crate::{
        AttributeDescriptor, Cardinality, DeductiveRule, Negation, Parameters, Premise,
        Proposition, Query, Term, Type, Value,
    };
    use dialog_corpus::Entity;
    use dialog_peer::helpers::{test_repo, test_session_with_peer};
    use futures_util::TryStreamExt;

    /// A premise reads the fields it binds and the required ones: an
    /// optional field left out, or bound to a blank, is dropped from
    /// the concept it reads; one bound to a variable stays, and so
    /// does every required field, named or not.
    #[dialog_common::test]
    fn it_narrows_a_premise_to_the_fields_it_binds() {
        let descriptor: ConceptDescriptor = serde_json::from_value(serde_json::json!({
            "with": {
                "name": { "the": "narrow/name", "as": "text:" },
                "nick": { "the": "narrow/nick", "as": "text:", "optional": true },
                "mood": { "the": "narrow/mood", "as": "text:", "optional": true }
            }
        }))
        .unwrap();
        let fields = |query: &ConceptQuery| -> Vec<String> {
            query.predicate.with().keys().map(String::from).collect()
        };

        let mut terms = Parameters::new();
        terms.insert("this".into(), Term::var("this"));
        let bare = ConceptQuery {
            predicate: descriptor.clone(),
            terms,
        }
        .narrowed();
        assert_eq!(
            fields(&bare),
            vec!["name"],
            "unnamed optionals go, required stays"
        );

        let mut terms = Parameters::new();
        terms.insert("this".into(), Term::var("this"));
        terms.insert("nick".into(), Term::var("nick"));
        terms.insert("mood".into(), Term::<Any>::blank());
        let bound = ConceptQuery {
            predicate: descriptor.clone(),
            terms,
        }
        .narrowed();
        assert_eq!(
            fields(&bound),
            vec!["name", "nick"],
            "a variable keeps its field, a blank does not"
        );

        let mut terms = Parameters::new();
        terms.insert("nick".into(), Term::var("nick"));
        terms.insert("mood".into(), Term::var("mood"));
        let full = ConceptQuery {
            predicate: descriptor.clone(),
            terms,
        }
        .narrowed();
        assert_eq!(
            full.predicate, descriptor,
            "nothing to drop leaves it as it is"
        );
    }

    // Note: Async tests are commented out due to Rust recursion limit issues in test compilation
    // with deeply nested async streams. The functionality is tested indirectly through integration
    // tests and the planning tests above verify the core logic.

    /// The exact path elects like any other: one rule derives the
    /// concept's only attribute and nothing is stored under it, so the
    /// rule re-headed onto the concept is its whole answer, and where
    /// its body offers two values for one entity a cardinality-one
    /// read sees one row.
    #[dialog_common::test]
    async fn it_elects_on_the_exact_path() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let thing = Entity::new()?;
        branch
            .transaction()
            .assert(the!("stuff/name").of(thing.clone()).is("a".to_string()))
            .assert(the!("stuff/name").of(thing.clone()).is("b".to_string()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let stuff = ConceptDescriptor::try_from(vec![(
            "name",
            AttributeDescriptor::new(
                the!("stuff/name"),
                "",
                Cardinality::Many,
                Some(Type::String),
            ),
        )])?;
        let member = ConceptDescriptor::try_from(vec![(
            "title",
            AttributeDescriptor::new(
                the!("member/title"),
                "",
                Cardinality::One,
                Some(Type::String),
            ),
        )])?;
        let mut terms = Parameters::new();
        terms.insert("this".to_string(), Term::<Any>::var("this"));
        terms.insert("name".to_string(), Term::<Any>::var("title"));
        let rule = DeductiveRule::new(
            member.clone(),
            vec![Premise::Assert(Proposition::Concept(ConceptQuery {
                terms,
                predicate: stuff,
            }))],
        )?;
        let mut registry = RuleRegistry::new();
        registry.register(rule)?;
        let source = TestEnv::new(&branch, &operator, registry);

        let mut terms = Parameters::new();
        terms.insert("this".to_string(), Term::<Any>::var("who"));
        terms.insert("title".to_string(), Term::<Any>::var("title"));
        let rows: Vec<Match> = ConceptQuery {
            terms,
            predicate: member,
        }
        .evaluate(Match::new().seed(), &source)
        .try_collect()
        .await?;
        assert_eq!(rows.len(), 1, "one title survives the election");
        assert_eq!(
            rows[0].lookup(&Term::<Any>::var("title"))?.content()?,
            Value::String("b".to_string()),
            "the greatest value wins"
        );
        Ok(())
    }

    #[dialog_common::test]
    async fn it_executes_concept_query() -> anyhow::Result<()> {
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
            .assert(the!("person/age").of(alice.clone()).is(25u32))
            .assert(the!("person/name").of(bob.clone()).is("Bob".to_string()))
            .assert(the!("person/age").of(bob.clone()).is(30u32))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());

        // Create a person concept
        let concept = ConceptDescriptor::try_from(vec![
            (
                "name",
                AttributeDescriptor::new(
                    the!("person/name"),
                    "",
                    Cardinality::One,
                    Some(Type::String),
                ),
            ),
            (
                "age",
                AttributeDescriptor::new(
                    the!("person/age"),
                    "",
                    Cardinality::One,
                    Some(Type::UnsignedInt),
                ),
            ),
        ])
        .unwrap();

        let mut terms = Parameters::new();
        terms.insert("this".to_string(), Term::var("person"));
        terms.insert("name".to_string(), Term::var("name"));
        terms.insert("age".to_string(), Term::var("age"));

        let application = ConceptQuery {
            terms,
            predicate: concept,
        };

        // Execute the query
        let selection =
            TryStreamExt::try_collect::<Vec<_>>(application.evaluate(Match::new().seed(), &source))
                .await?;

        // Should find both Alice and Bob with their name and age
        assert_eq!(selection.len(), 2, "Should find 2 people");

        let name_param = Term::var("name");
        let age_param = Term::var("age");

        let mut found_alice = false;
        let mut found_bob = false;

        for match_result in selection.iter() {
            let name = match_result.lookup(&name_param)?.content()?;
            let age = match_result.lookup(&age_param)?.content()?;

            match name {
                Value::String(n) if n == "Alice" => {
                    assert_eq!(age, Value::UnsignedInt(25), "Alice should be 25");
                    found_alice = true;
                }
                Value::String(n) if n == "Bob" => {
                    assert_eq!(age, Value::UnsignedInt(30), "Bob should be 30");
                    found_bob = true;
                }
                _ => panic!("Unexpected person: {:?}", name),
            }
        }

        assert!(found_alice, "Should find Alice");
        assert!(found_bob, "Should find Bob");

        Ok(())
    }

    /// End-to-end: a concept with a `maybe` attribute returns
    /// rows for entities that lack the optional fact, with the
    /// optional slot bound to `Binding::Absent`. Entities that
    /// have the fact get `Binding::Present(value)` for the slot.
    /// This is the v2 set-widening behavior at the concept
    /// projection layer, realized by the `OptionalAttributeQuery` left-join the
    /// concept lowering emits for `maybe` fields.
    #[dialog_common::test]
    async fn it_executes_concept_with_optional_field() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice = Entity::new()?;
        let bob = Entity::new()?;

        // Alice has both name and nickname; Bob has only name.
        branch
            .transaction()
            .assert(
                the!("person/name")
                    .of(alice.clone())
                    .is("Alice".to_string()),
            )
            .assert(
                the!("person/nickname")
                    .of(alice.clone())
                    .is("Ali".to_string()),
            )
            .assert(the!("person/name").of(bob.clone()).is("Bob".to_string()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());

        let concept = ConceptDescriptor::try_from(vec![
            (
                "name".to_string(),
                ConceptFieldDescriptor::required(AttributeDescriptor::new(
                    the!("person/name"),
                    "",
                    Cardinality::One,
                    Some(Type::String),
                )),
            ),
            (
                "nickname".to_string(),
                ConceptFieldDescriptor::optional(AttributeDescriptor::new(
                    the!("person/nickname"),
                    "",
                    Cardinality::One,
                    Some(Type::String),
                )),
            ),
        ])
        .unwrap();

        let mut terms = Parameters::new();
        terms.insert("this".to_string(), Term::var("person"));
        terms.insert("name".to_string(), Term::var("name"));
        terms.insert("nickname".to_string(), Term::var("nickname"));

        let application = ConceptQuery {
            terms,
            predicate: concept,
        };

        let selection =
            TryStreamExt::try_collect::<Vec<_>>(application.evaluate(Match::new().seed(), &source))
                .await?;

        assert_eq!(
            selection.len(),
            2,
            "Should find 2 people (both Alice and Bob)"
        );

        let nickname_param = Term::var("nickname");
        let name_param = Term::var("name");

        let mut found_alice_with_nickname = false;
        let mut found_bob_without_nickname = false;
        for match_result in selection.iter() {
            let name = match_result.lookup(&name_param)?.content()?;
            let nickname = match_result.lookup(&nickname_param)?;
            match (&name, nickname) {
                (Value::String(n), Binding::Present(Value::String(nick)))
                    if n == "Alice" && nick == "Ali" =>
                {
                    found_alice_with_nickname = true;
                }
                (Value::String(n), Binding::Absent) if n == "Bob" => {
                    found_bob_without_nickname = true;
                }
                _ => panic!(
                    "unexpected (name, nickname): ({:?}, {:?})",
                    name,
                    match_result.lookup(&nickname_param)
                ),
            }
        }
        assert!(
            found_alice_with_nickname,
            "Alice should have nickname Present"
        );
        assert!(
            found_bob_without_nickname,
            "Bob should have nickname Absent"
        );

        Ok(())
    }

    /// Regression (PR #348): a `this`-unbound concept query whose
    /// alphabetically-first field is *optional* must still set-widen
    /// it, not drop entities that lack the optional fact. `bio`
    /// (optional) sorts before `name` (required); Alice has only
    /// `name`, Bob has both. Both must be returned (Alice's `bio`
    /// Absent, Bob's Present).
    ///
    /// Fixed by making an optional attribute *require* its entity
    /// (`of`) bound rather than letting the choice group bind it: an
    /// unbound-entity optional scan suppresses its `Absent` fallback,
    /// so it must never lead an unbound scan. Feasibility now forces a
    /// required premise (`name`) to bind `this` first; the optional
    /// `bio` then runs with `this` known and set-widens correctly.
    #[dialog_common::test]
    async fn it_set_widens_optional_field_sorted_before_required() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice = Entity::new()?;
        let bob = Entity::new()?;

        // Alice has only name; Bob has both name and bio.
        branch
            .transaction()
            .assert(
                the!("person/name")
                    .of(alice.clone())
                    .is("Alice".to_string()),
            )
            .assert(the!("person/name").of(bob.clone()).is("Bob".to_string()))
            .assert(the!("person/bio").of(bob.clone()).is("Hi".to_string()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());

        // `bio` (optional) sorts before `name` (required).
        let concept = ConceptDescriptor::try_from(vec![
            (
                "bio".to_string(),
                ConceptFieldDescriptor::optional(AttributeDescriptor::new(
                    the!("person/bio"),
                    "",
                    Cardinality::One,
                    Some(Type::String),
                )),
            ),
            (
                "name".to_string(),
                ConceptFieldDescriptor::required(AttributeDescriptor::new(
                    the!("person/name"),
                    "",
                    Cardinality::One,
                    Some(Type::String),
                )),
            ),
        ])
        .unwrap();

        let mut terms = Parameters::new();
        terms.insert("this".to_string(), Term::var("person"));
        terms.insert("name".to_string(), Term::var("name"));
        terms.insert("bio".to_string(), Term::var("bio"));

        let application = ConceptQuery {
            terms,
            predicate: concept,
        };

        let selection =
            TryStreamExt::try_collect::<Vec<_>>(application.evaluate(Match::new().seed(), &source))
                .await?;

        assert_eq!(
            selection.len(),
            2,
            "Should find 2 people (both Alice and Bob), even though the \
             optional `bio` field sorts before the required `name`"
        );

        let name_param = Term::var("name");
        let bio_param = Term::var("bio");

        let mut found_alice_without_bio = false;
        let mut found_bob_with_bio = false;
        for match_result in selection.iter() {
            let name = match_result.lookup(&name_param)?.content()?;
            let bio = match_result.lookup(&bio_param)?;
            match (&name, bio) {
                (Value::String(n), Binding::Absent) if n == "Alice" => {
                    found_alice_without_bio = true;
                }
                (Value::String(n), Binding::Present(Value::String(b)))
                    if n == "Bob" && b == "Hi" =>
                {
                    found_bob_with_bio = true;
                }
                _ => panic!(
                    "unexpected (name, bio): ({:?}, {:?})",
                    name,
                    match_result.lookup(&bio_param)
                ),
            }
        }
        assert!(found_alice_without_bio, "Alice should have bio Absent");
        assert!(found_bob_with_bio, "Bob should have bio Present");

        Ok(())
    }

    /// End-to-end: a `#[derive(Concept)]` struct with an `Option<T>`
    /// field round-trips through the full query pipeline. Alice has
    /// both `name` and `nickname`; Bob has only `name`. The macro
    /// emits `Term<Option<String>>` for the `nickname` field; at
    /// realize time, Alice's nickname appears as `Some(_)` and Bob's
    /// as `None`.
    #[dialog_common::test]
    async fn it_executes_macro_concept_with_optional_field() -> anyhow::Result<()> {
        mod employee {
            use crate::Attribute;

            /// Employee given name
            #[derive(Attribute, Clone, PartialEq)]
            #[domain("person")]
            pub struct Name(pub String);

            /// Employee preferred nickname
            #[derive(Attribute, Clone, PartialEq)]
            #[domain("person")]
            pub struct Nickname(pub String);
        }

        /// Employee with required name and optional nickname.
        #[derive(crate::Concept, Debug, Clone)]
        pub struct Employee {
            /// Employee entity
            pub this: Entity,
            /// Required given name
            pub name: employee::Name,
            /// Optional nickname
            pub nickname: Option<employee::Nickname>,
        }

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
            .assert(
                the!("person/nickname")
                    .of(alice.clone())
                    .is("Ali".to_string()),
            )
            .assert(the!("person/name").of(bob.clone()).is("Bob".to_string()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());

        let query = Query::<Employee>::default();
        let employees: Vec<Employee> = query.perform(&source).try_collect().await?;

        assert_eq!(employees.len(), 2);

        let mut found_alice = false;
        let mut found_bob = false;
        for emp in employees {
            match emp.name.0.as_str() {
                "Alice" => {
                    assert_eq!(
                        emp.nickname.as_ref().map(|n| n.0.as_str()),
                        Some("Ali"),
                        "Alice should have nickname Some(Ali)"
                    );
                    found_alice = true;
                }
                "Bob" => {
                    assert!(emp.nickname.is_none(), "Bob should have nickname None");
                    found_bob = true;
                }
                other => panic!("Unexpected name: {other}"),
            }
        }
        assert!(found_alice && found_bob);

        Ok(())
    }

    #[dialog_common::test]
    async fn it_executes_query_with_bound_entity() -> anyhow::Result<()> {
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
            .assert(the!("person/age").of(alice.clone()).is(25u32))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());

        // Create a person concept
        let concept = ConceptDescriptor::try_from(vec![
            (
                "name",
                AttributeDescriptor::new(
                    the!("person/name"),
                    "",
                    Cardinality::One,
                    Some(Type::String),
                ),
            ),
            (
                "age",
                AttributeDescriptor::new(
                    the!("person/age"),
                    "",
                    Cardinality::One,
                    Some(Type::UnsignedInt),
                ),
            ),
        ])
        .unwrap();

        let mut terms = Parameters::new();
        terms.insert("this".to_string(), Term::var("person"));
        terms.insert("name".to_string(), Term::var("name"));
        terms.insert("age".to_string(), Term::var("age"));

        let application = ConceptQuery {
            terms,
            predicate: concept,
        };

        // Create evaluation context with bound entity in the match
        let mut input = Match::new();
        let person_param = Term::var("person");
        input.bind(&person_param, Value::from(alice))?;

        // Execute with bound entity via match
        application
            .evaluate(input.seed(), &source)
            .try_vec()
            .await?;

        Ok(())
    }

    #[dialog_common::test]
    fn it_operates_on_concept_conclusion() {
        let concept = ConceptDescriptor::try_from(vec![
            (
                "name",
                AttributeDescriptor::new(
                    the!("person/name"),
                    "Person name",
                    Cardinality::One,
                    Some(Type::String),
                ),
            ),
            (
                "age",
                AttributeDescriptor::new(
                    the!("person/age"),
                    "Person age",
                    Cardinality::One,
                    Some(Type::UnsignedInt),
                ),
            ),
        ])
        .unwrap();

        // Test that attributes are present
        let param_names: Vec<&str> = concept.with().keys().collect();
        assert!(param_names.contains(&"name"));
        assert!(param_names.contains(&"age"));
        assert!(!param_names.contains(&"height"));
        // "this" parameter is implied but not in attributes
    }

    #[dialog_common::test]
    fn it_creates_concept_descriptor() {
        let concept = ConceptDescriptor::try_from(vec![(
            "name".to_string(),
            AttributeDescriptor::new(
                the!("person/name"),
                "Person name",
                Cardinality::One,
                Some(Type::String),
            ),
        )])
        .unwrap();

        // Operator is now a computed URI
        assert!(
            concept.this().to_string().starts_with("concept:"),
            "Operator should be a concept URI"
        );
        assert_eq!(concept.with().iter().count(), 1);
        assert!(concept.with().keys().any(|k| k == "name"));
    }

    #[dialog_common::test]
    fn it_analyzes_concept_application() {
        let concept = ConceptDescriptor::try_from(vec![
            (
                "name".to_string(),
                AttributeDescriptor::new(
                    the!("person/name"),
                    "Person name",
                    Cardinality::One,
                    Some(Type::String),
                ),
            ),
            (
                "age".to_string(),
                AttributeDescriptor::new(
                    the!("person/age"),
                    "Person age",
                    Cardinality::One,
                    Some(Type::UnsignedInt),
                ),
            ),
        ])
        .unwrap();

        let mut terms = Parameters::new();
        terms.insert("name".to_string(), Term::var("person_name"));
        terms.insert("age".to_string(), Term::var("person_age"));

        let concept_app = ConceptQuery {
            terms,
            predicate: concept,
        };

        let cost = concept_app.estimate(&Environment::new());
        assert_eq!(cost, Some(2200));

        let schema = concept_app.schema();

        assert_eq!(schema.iter().count(), 3);
        assert!(schema.get("this").is_some());
        assert!(schema.get("name").is_some());
        assert!(schema.get("age").is_some());
    }

    #[dialog_common::test]
    fn it_extracts_deductive_rule_parameters() {
        let predicate = ConceptDescriptor::try_from([
            (
                "name".to_string(),
                AttributeDescriptor::new(
                    the!("person/name"),
                    "Person name",
                    Cardinality::One,
                    Some(Type::String),
                ),
            ),
            (
                "age".to_string(),
                AttributeDescriptor::new(
                    the!("person/age"),
                    "Person age",
                    Cardinality::One,
                    Some(Type::UnsignedInt),
                ),
            ),
        ])
        .unwrap();
        let rule = DeductiveRule::from(&predicate);

        let params: HashSet<String> = rule.parameters().collect();
        assert!(params.contains("this"));
        assert!(params.contains("name"));
        assert!(params.contains("age"));
        assert_eq!(params.len(), 3);
    }

    #[dialog_common::test]
    fn it_constructs_premises() {
        let relation = AttributeQuery::new(
            Term::from(the!("person/name")),
            Term::var("person"),
            Term::constant("Alice".to_string()),
            Term::blank(),
            None,
        );

        let premise = Premise::from(relation);

        match premise {
            Premise::Assert(Proposition::Attribute(_)) => {
                // Expected case - AttributeQuery produces Attribute premise
            }
            _ => panic!("Expected Attribute application"),
        }
    }

    #[dialog_common::test]
    fn it_produces_expected_error_types() {
        // Test AnalyzerError creation
        let predicate = ConceptDescriptor::try_from(vec![(
            "name",
            AttributeDescriptor::new(the!("test/name"), "", Cardinality::One, Some(Type::String)),
        )])
        .unwrap();
        let rule = DeductiveRule::from(&predicate);

        let analyzer_error = AnalyzerError::UnusedParameter {
            rule: Box::new(rule.clone().into()),
            parameter: "test_param".to_string(),
        };

        // Test conversion to TypeError
        let type_error: TypeError = analyzer_error.into();
        match &type_error {
            TypeError::UnusedParameter { rule: r, parameter } => {
                // Operator is now a computed URI
                assert!(
                    r.conclusion().this().to_string().starts_with("concept:"),
                    "Operator should be a concept URI"
                );
                assert_eq!(parameter, "test_param");
            }
            _ => panic!("Expected UnusedParameter variant"),
        }
    }

    #[dialog_common::test]
    fn it_handles_application_variants() {
        // Test Attribute application
        let relation = AttributeQuery::new(
            Term::from(the!("test/attr")),
            Term::blank(),
            Term::blank(),
            Term::blank(),
            None,
        );
        let app = Proposition::Attribute(Box::new(relation));

        match app {
            Proposition::Attribute(_) => {
                // Expected
            }
            _ => panic!("Expected Attribute variant"),
        }

        // Test other variants exist
        let mut terms = Parameters::new();
        terms.insert("test".to_string(), Term::var("test_var"));
        let concept_app = Proposition::Concept(ConceptQuery {
            terms,
            predicate: ConceptDescriptor::try_from([(
                "name",
                AttributeDescriptor::new(
                    the!("test/name"),
                    "Test name",
                    Cardinality::One,
                    Some(Type::String),
                ),
            )])
            .unwrap(),
        });

        match concept_app {
            Proposition::Concept(_) => {
                // Expected
            }
            _ => panic!("Expected Realize variant"),
        }
    }

    #[dialog_common::test]
    fn it_constructs_negation() {
        let relation = AttributeQuery::new(
            Term::from(the!("test/attr")),
            Term::blank(),
            Term::blank(),
            Term::blank(),
            None,
        );
        let app = Proposition::Attribute(Box::new(relation));
        let negation = Negation(app);

        // Test that negation wraps the application
        match negation {
            Negation(Proposition::Attribute(_)) => {
                // Expected
            }
            _ => panic!("Expected wrapped Attribute application"),
        }
    }

    #[dialog_common::test]
    async fn it_respects_constant_entity_parameter() -> anyhow::Result<()> {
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

        let concept = ConceptDescriptor::try_from(vec![(
            "name",
            AttributeDescriptor::new(
                the!("person/name"),
                "Person name",
                Cardinality::One,
                Some(Type::String),
            ),
        )])
        .unwrap();

        // Query with constant entity - should only return Alice
        let mut terms = Parameters::new();
        terms.insert(
            "this".to_string(),
            Term::Constant(Value::Entity(alice.clone())),
        );
        terms.insert("name".to_string(), Term::var("name"));

        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
        let app = ConceptQuery {
            terms,
            predicate: concept,
        };
        let selection =
            TryStreamExt::try_collect::<Vec<_>>(app.evaluate(Match::new().seed(), &source)).await?;

        assert_eq!(
            selection.len(),
            1,
            "Should find only Alice, not both people"
        );
        assert_eq!(
            selection[0].lookup(&Term::var("name"))?.content()?,
            Value::String("Alice".to_string())
        );

        Ok(())
    }

    /// The most a concept read's stream may take, in bytes. It measures
    /// 1,696 on a 64-bit target with rustc 1.97; the room above that is
    /// for a toolchain laying it out differently, not for growth.
    const READ_STREAM_LIMIT: usize = 2048;

    /// A read is returned by value and moved into the box it is polled
    /// from, so its size is copied on every read, whichever path the read
    /// takes. It was 12 KB, most of it two inline copies of the inner
    /// evaluation, which is now boxed (dialog-db/dialog-db#781,
    /// dialog-db/dialog-db#806).
    #[dialog_common::test]
    async fn it_keeps_a_read_small_enough_to_move() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let concept = ConceptDescriptor::try_from(vec![(
            "name",
            AttributeDescriptor::new(
                the!("person/name"),
                "Person name",
                Cardinality::One,
                Some(Type::String),
            ),
        )])
        .unwrap();
        let mut terms = Parameters::new();
        terms.insert("this".to_string(), Term::var("this"));
        terms.insert("name".to_string(), Term::var("name"));

        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
        let app = ConceptQuery {
            terms,
            predicate: concept,
        };
        let read = app.evaluate(Match::new().seed(), &source);
        let size = mem::size_of_val(&read);
        assert!(
            size <= READ_STREAM_LIMIT,
            "a concept read is {size} bytes, over the {READ_STREAM_LIMIT} it is held to: \
             box what a plain read does not run"
        );

        Ok(())
    }

    #[dialog_common::test]
    async fn it_respects_constant_attribute_parameter() -> anyhow::Result<()> {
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
            .assert(the!("person/age").of(alice.clone()).is(25u32))
            .assert(the!("person/name").of(bob.clone()).is("Bob".to_string()))
            .assert(the!("person/age").of(bob.clone()).is(30u32))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let concept = ConceptDescriptor::try_from(vec![
            (
                "name",
                AttributeDescriptor::new(
                    the!("person/name"),
                    "Person name",
                    Cardinality::One,
                    Some(Type::String),
                ),
            ),
            (
                "age",
                AttributeDescriptor::new(
                    the!("person/age"),
                    "Person age",
                    Cardinality::One,
                    Some(Type::UnsignedInt),
                ),
            ),
        ])
        .unwrap();

        // Query with constant name value - should only return Bob
        let mut terms = Parameters::new();
        terms.insert("this".to_string(), Term::var("entity"));
        terms.insert("name".to_string(), Term::constant("Bob".to_string()));
        terms.insert("age".to_string(), Term::var("age"));

        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
        let app = ConceptQuery {
            terms,
            predicate: concept,
        };
        let selection =
            TryStreamExt::try_collect::<Vec<_>>(app.evaluate(Match::new().seed(), &source)).await?;

        assert_eq!(selection.len(), 1, "Should find only Bob");
        assert_eq!(
            selection[0].lookup(&Term::var("entity"))?.content()?,
            Value::Entity(bob.clone())
        );
        assert_eq!(
            selection[0].lookup(&Term::var("age"))?.content()?,
            Value::UnsignedInt(30)
        );

        Ok(())
    }

    #[dialog_common::test]
    async fn it_respects_multiple_constant_parameters() -> anyhow::Result<()> {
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
            .assert(the!("person/age").of(alice.clone()).is(25u32))
            .assert(the!("person/name").of(bob.clone()).is("Bob".to_string()))
            .assert(the!("person/age").of(bob.clone()).is(30u32))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let concept = ConceptDescriptor::try_from(vec![
            (
                "name",
                AttributeDescriptor::new(
                    the!("person/name"),
                    "Person name",
                    Cardinality::One,
                    Some(Type::String),
                ),
            ),
            (
                "age",
                AttributeDescriptor::new(
                    the!("person/age"),
                    "Person age",
                    Cardinality::One,
                    Some(Type::UnsignedInt),
                ),
            ),
        ])
        .unwrap();

        // Query with both name and age constants - should only match Alice
        let mut terms = Parameters::new();
        terms.insert("this".to_string(), Term::var("entity"));
        terms.insert("name".to_string(), Term::constant("Alice".to_string()));
        terms.insert("age".to_string(), Term::constant(25u32));

        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
        let app = ConceptQuery {
            terms,
            predicate: concept,
        };
        let selection =
            TryStreamExt::try_collect::<Vec<_>>(app.evaluate(Match::new().seed(), &source)).await?;

        assert_eq!(
            selection.len(),
            1,
            "Should find only Alice with exact name and age match"
        );
        assert_eq!(
            selection[0].lookup(&Term::var("entity"))?.content()?,
            Value::Entity(alice.clone())
        );

        Ok(())
    }

    /// Build a representative two-attribute Person concept query with mixed
    /// variable / constant bindings for the serde round-trip tests.
    fn sample_concept_query() -> ConceptQuery {
        let predicate = ConceptDescriptor::try_from(vec![
            (
                "name",
                AttributeDescriptor::new(
                    the!("person/name"),
                    "",
                    Cardinality::One,
                    Some(Type::String),
                ),
            ),
            (
                "age",
                AttributeDescriptor::new(
                    the!("person/age"),
                    "",
                    Cardinality::One,
                    Some(Type::UnsignedInt),
                ),
            ),
        ])
        .unwrap();

        let mut terms = Parameters::new();
        terms.insert("this".into(), Term::<Any>::var("entity"));
        terms.insert("name".into(), Term::Constant(Value::String("Alice".into())));
        terms.insert("age".into(), Term::<Any>::var("age"));

        ConceptQuery { predicate, terms }
    }

    #[dialog_common::test]
    fn it_serializes_concept_query_in_formal_notation_shape() {
        let cq = sample_concept_query();
        let value: serde_json::Value = serde_json::to_value(&cq).expect("serialize");

        let obj = value.as_object().expect("object");
        assert_eq!(
            obj.keys().collect::<BTreeSet<_>>(),
            ["assert".to_string(), "where".to_string()]
                .iter()
                .collect::<BTreeSet<_>>(),
            "ConceptQuery must serialize as {{assert, where}}"
        );

        assert!(
            value["assert"].is_object(),
            "`assert` must hold the concept descriptor"
        );
        assert!(
            value["where"].is_object(),
            "`where` must hold the parameter map"
        );
    }

    #[dialog_common::test]
    fn it_round_trips_concept_query_through_json() {
        let cq = sample_concept_query();

        let json = serde_json::to_string(&cq).expect("serialize");
        let restored: ConceptQuery = serde_json::from_str(&json).expect("deserialize");

        assert_eq!(
            restored.predicate.this(),
            cq.predicate.this(),
            "predicate content hash must survive round-trip"
        );

        let original_keys: BTreeSet<&String> = cq.terms.keys().collect();
        let restored_keys: BTreeSet<&String> = restored.terms.keys().collect();
        assert_eq!(
            original_keys, restored_keys,
            "parameter names must survive round-trip"
        );

        for (name, original_term) in cq.terms.iter() {
            assert_eq!(
                restored.terms.get(name),
                Some(original_term),
                "binding for `{name}` must survive round-trip"
            );
        }
    }

    #[dialog_common::test]
    fn it_matches_proposition_concept_serialization() {
        let cq = sample_concept_query();
        let prop: Proposition = cq.clone().into();

        let cq_json = serde_json::to_value(&cq).expect("serialize");
        let prop_json = serde_json::to_value(&prop).expect("serialize");

        assert_eq!(
            cq_json, prop_json,
            "ConceptQuery and Proposition::Concept must produce identical JSON"
        );
    }

    #[dialog_common::test]
    fn it_validates_concept_query_deserialization() {
        let only_assert = serde_json::json!({ "assert": { "with": {
            "name": { "the": "person/name", "as": "text:" }
        }}});
        assert!(
            serde_json::from_value::<ConceptQuery>(only_assert).is_err(),
            "missing `where` must fail to deserialize"
        );

        let only_where = serde_json::json!({ "where": {} });
        assert!(
            serde_json::from_value::<ConceptQuery>(only_where).is_err(),
            "missing `assert` must fail to deserialize"
        );

        // Unknown fields are ignored, consistent with other formal-notation
        // types in this crate. This keeps wire-format readers tolerant of
        // forward-compatible additions.
        let extra_field = serde_json::json!({
            "assert": { "with": { "name": { "the": "person/name", "as": "text:" } } },
            "where": {},
            "stranger": true,
        });
        assert!(
            serde_json::from_value::<ConceptQuery>(extra_field).is_ok(),
            "unknown fields must be ignored on deserialize"
        );
    }

    /// The `(this, value)` rows an attribute concept over `the` yields,
    /// sorted, read with both free.
    async fn relation_rows(source: &TestEnv<'_>, the: &str) -> anyhow::Result<Vec<(Value, Value)>> {
        let predicate = ConceptDescriptor::of_attribute(&ConceptFieldDescriptor::required(
            AttributeDescriptor::new(
                the.parse().expect("a selector"),
                "",
                Cardinality::Many,
                Some(Type::String),
            ),
        ));
        let mut terms = Parameters::new();
        terms.insert("this".into(), Term::var("who"));
        terms.insert(ConceptDescriptor::VALUE.into(), Term::var("what"));
        let rows = ConceptQuery { terms, predicate }
            .evaluate(Match::new().seed(), source)
            .try_vec()
            .await?;
        let mut pairs: Vec<(Value, Value)> = rows
            .iter()
            .map(|row| {
                Ok((
                    row.lookup(&Term::var("who"))?.content()?,
                    row.lookup(&Term::var("what"))?.content()?,
                ))
            })
            .collect::<Result<_, EvaluationError>>()?;
        pairs.sort_by_key(|pair| format!("{pair:?}"));
        Ok(pairs)
    }

    /// A cardinality-one read returns the newest claim of a cell, and a
    /// cardinality-many read every claim: with `org/salary` holding 300
    /// and then 200, one reads 200 and many reads both.
    #[dialog_common::test]
    async fn it_reads_a_cell_under_its_cardinality() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let alice: Entity = "id:alice".parse()?;
        for salary in [300u64, 200] {
            branch
                .transaction()
                .assert(
                    the!("org/salary")
                        .of(alice.clone())
                        .is(salary)
                        .cardinality(Cardinality::Many),
                )
                .commit()
                .publish()
                .perform(&operator)
                .await?;
        }
        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());

        let read = async |cardinality: Cardinality| -> anyhow::Result<Vec<u64>> {
            let predicate = ConceptDescriptor::of_attribute(&ConceptFieldDescriptor::required(
                AttributeDescriptor::new(
                    "org/salary".parse().expect("a selector"),
                    "",
                    cardinality,
                    Some(Type::UnsignedInt),
                ),
            ));
            let mut terms = Parameters::new();
            terms.insert("this".into(), Term::<Any>::constant(alice.clone()));
            terms.insert(ConceptDescriptor::VALUE.into(), Term::var("salary"));
            let rows = ConceptQuery { terms, predicate }
                .evaluate(Match::new().seed(), &source)
                .try_vec()
                .await?;
            let mut values: Vec<u64> = rows
                .iter()
                .map(|row| {
                    Ok(match row.lookup(&Term::var("salary"))?.content()? {
                        Value::UnsignedInt(value) => value as u64,
                        other => anyhow::bail!("not a salary: {other:?}"),
                    })
                })
                .collect::<anyhow::Result<_>>()?;
            values.sort();
            Ok(values)
        };
        assert_eq!(read(Cardinality::One).await?, vec![200]);
        assert_eq!(read(Cardinality::Many).await?, vec![200, 300]);
        Ok(())
    }

    /// A rule that cannot be evaluated within the layer a read names fails
    /// the read with [`EvaluationError::UnlayeredRule`], rather than answer
    /// it with the rule evaluated across every layer. Read with the rule
    /// rewritten, the read answers what the primary derives.
    #[dialog_common::test]
    async fn it_fails_a_read_in_a_layer_a_rule_cannot_be_evaluated_within() -> anyhow::Result<()> {
        use crate::rule::deductive::within::with_failing_rewrite;

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let a: Entity = "id:a".parse()?;
        branch
            .transaction()
            .assert(the!("graph/node").of(a.clone()).is("a".to_string()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let field = || {
            AttributeDescriptor::new(
                "graph/odd".parse().expect("a selector"),
                "",
                Cardinality::One,
                Some(Type::String),
            )
        };
        let rule = DeductiveRule::new(
            ConceptDescriptor::try_from(vec![("name", field())])?,
            vec![reading(
                the!("graph/node"),
                Term::<Entity>::var("this"),
                Term::var("name"),
                Some(Cardinality::One),
            )],
        )?;
        let mut registry = RuleRegistry::new();
        registry.register(rule)?;
        let source = TestEnv::new(&branch, &operator, registry);
        let memory: Entity = "memory:".parse()?;
        let read = || {
            let predicate = ConceptDescriptor::of_attribute(&ConceptFieldDescriptor::required(
                field().in_layer(Term::from(memory.clone())),
            ));
            let mut terms = Parameters::new();
            terms.insert("this".into(), Term::var("who"));
            terms.insert(ConceptDescriptor::VALUE.into(), Term::var("what"));
            ConceptQuery { terms, predicate }
        };
        let failed = with_failing_rewrite(async || {
            read()
                .evaluate(Match::new().seed(), &source)
                .try_vec()
                .await
        })
        .await;
        assert!(
            matches!(failed, Err(EvaluationError::UnlayeredRule { .. })),
            "{failed:?}"
        );
        let rows = read()
            .evaluate(Match::new().seed(), &source)
            .try_vec()
            .await?;
        let read: Vec<Binding> = rows
            .iter()
            .map(|row| row.lookup(&Term::var("what")))
            .collect::<Result<_, _>>()?;
        assert_eq!(read, vec![Binding::Present(Value::String("a".into()))]);
        Ok(())
    }

    /// A rule body naming a derived relation by an attribute premise
    /// reads the derived candidates too: `graph/even(x) := n :-
    /// graph/odd(x) = n` sees the `graph/odd` a rule derives beside the
    /// one stored, and `graph/lonely(x) := t :- graph/tag(x) = t,
    /// unless graph/odd(x)` excludes an entity whose `graph/odd` is
    /// derived, where a stored scan would have missed it. `graph/twice`
    /// reads `graph/even`, under which nothing is stored, so its one
    /// rule is its covering rule, and the covering rule reads the
    /// derived relation the same way.
    #[dialog_common::test]
    async fn it_reads_derived_candidates_through_an_attribute_premise() -> anyhow::Result<()> {
        use crate::negation::Negation;

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let a: Entity = "id:a".parse()?;
        let b: Entity = "id:b".parse()?;
        let c: Entity = "id:c".parse()?;
        let d: Entity = "id:d".parse()?;
        branch
            .transaction()
            .assert(the!("graph/node").of(a.clone()).is("a".to_string()))
            .assert(the!("graph/node").of(b.clone()).is("b".to_string()))
            .assert(the!("graph/odd").of(c.clone()).is("c".to_string()))
            .assert(the!("graph/tag").of(a.clone()).is("A".to_string()))
            .assert(the!("graph/tag").of(d.clone()).is("D".to_string()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let relation = |the: &str| -> ConceptDescriptor {
            ConceptDescriptor::try_from(vec![(
                "name",
                AttributeDescriptor::new(
                    the.parse().expect("a selector"),
                    "",
                    Cardinality::One,
                    Some(Type::String),
                ),
            )])
            .expect("a concept")
        };
        let scan = |the: &str, value: &str| -> Premise {
            reading(
                the.parse::<crate::Relation>().expect("a selector"),
                Term::<Entity>::var("this"),
                Term::var(value),
                Some(Cardinality::One),
            )
        };
        let odd = DeductiveRule::new(relation("graph/odd"), vec![scan("graph/node", "name")])?;
        let even = DeductiveRule::new(relation("graph/even"), vec![scan("graph/odd", "name")])?;
        let twice = DeductiveRule::new(relation("graph/twice"), vec![scan("graph/even", "name")])?;
        let lonely = DeductiveRule::new(
            relation("graph/lonely"),
            vec![
                scan("graph/tag", "name"),
                match reading(
                    the!("graph/odd"),
                    Term::<Entity>::var("this"),
                    Term::blank(),
                    None,
                ) {
                    Premise::Assert(read) => Premise::Unless(Negation(read)),
                    other => other,
                },
            ],
        )?;
        let mut registry = RuleRegistry::new();
        registry.register(odd)?;
        registry.register(even)?;
        registry.register(lonely)?;
        registry.register(twice)?;
        let source = TestEnv::new(&branch, &operator, registry);

        let text = |value: &str| Value::String(value.into());
        let all = vec![
            (Value::Entity(a.clone()), text("a")),
            (Value::Entity(b.clone()), text("b")),
            (Value::Entity(c.clone()), text("c")),
        ];
        assert_eq!(
            relation_rows(&source, "graph/even").await?,
            all,
            "the stored and the derived odd values are both even"
        );
        assert_eq!(
            relation_rows(&source, "graph/twice").await?,
            all,
            "the covering rule reads the derived relation too"
        );
        assert_eq!(
            relation_rows(&source, "graph/lonely").await?,
            vec![(Value::Entity(d.clone()), text("D"))],
            "a derived odd excludes its entity from the negation"
        );
        Ok(())
    }

    /// Reducing-rule evaluation: the `reduce` clause end to end
    /// through `ConceptQuery::evaluate` (milestone A3,
    /// `notes/aggregation.md`).
    mod reducing {
        use super::*;
        use crate::rule::DeductiveRuleDescriptor;

        fn compile(json: serde_json::Value) -> DeductiveRule {
            let descriptor: DeductiveRuleDescriptor =
                serde_json::from_value(json).expect("descriptor parses");
            descriptor.compile().expect("rule compiles")
        }

        /// A rule offers one candidate per employee salary under the
        /// department's `org.dept/salary`, and a field reading that
        /// relation picks among them: the greatest under `max`, the
        /// least under `min`, every distinct value under `all`. A
        /// candidate is a fact, so two employees on one salary are one
        /// value of the relation.
        #[dialog_common::test]
        async fn it_chooses_among_the_candidates_a_rule_offers() -> anyhow::Result<()> {
            let (operator, profile) = test_session_with_peer().await;
            let repo = test_repo(&operator, &profile).await;
            let branch = repo.branch("main").open().perform(&operator).await?;

            let dept: Entity = "id:dept-a".parse()?;
            let alice: Entity = "id:alice".parse()?;
            let bob: Entity = "id:bob".parse()?;
            let carol: Entity = "id:carol".parse()?;

            branch
                .transaction()
                .assert(the!("org.employee/dept").of(alice.clone()).is(dept.clone()))
                .assert(the!("org.employee/salary").of(alice.clone()).is(100u32))
                .assert(the!("org.employee/dept").of(bob.clone()).is(dept.clone()))
                .assert(the!("org.employee/salary").of(bob.clone()).is(100u32))
                .assert(the!("org.employee/dept").of(carol.clone()).is(dept.clone()))
                .assert(the!("org.employee/salary").of(carol.clone()).is(200u32))
                .commit()
                .publish()
                .perform(&operator)
                .await?;

            let rule = compile(serde_json::json!({
                "deduce": { "with": {
                    "salary": { "the": "org.dept/salary", "as": "natural:", "cardinality": "many" }
                }},
                "when": [{
                    "assert": { "with": {
                        "dept": { "the": "org.employee/dept", "as": "entity:" },
                        "salary": { "the": "org.employee/salary", "as": "natural:" }
                    }},
                    "where": {
                        "this": { "?": { "name": "employee" } },
                        "dept": { "?": { "name": "this" } },
                        "salary": { "?": { "name": "salary" } }
                    }
                }]
            }));
            let mut registry = RuleRegistry::new();
            registry.register(rule)?;
            let source = TestEnv::new(&branch, &operator, registry);

            let read = |pick: &str| -> ConceptDescriptor {
                serde_json::from_value(serde_json::json!({ "with": {
                    "n": { "the": "org.dept/salary", "as": "natural:", "pick": pick }
                }}))
                .expect("a concept over the relation")
            };
            for (select, expected) in [
                ("max", vec![200u128]),
                ("min", vec![100]),
                ("all", vec![100, 200]),
            ] {
                let mut terms = Parameters::new();
                terms.insert("this".into(), Term::var("dept"));
                terms.insert("n".into(), Term::var("n"));
                let rows = ConceptQuery {
                    terms,
                    predicate: read(select),
                }
                .evaluate(Match::new().seed(), &source)
                .try_vec()
                .await?;
                let mut values: Vec<(Value, Value)> = rows
                    .iter()
                    .map(|row| {
                        Ok((
                            row.lookup(&Term::var("dept"))?.content()?,
                            row.lookup(&Term::var("n"))?.content()?,
                        ))
                    })
                    .collect::<Result<_, EvaluationError>>()?;
                values.sort_by_key(|pair| format!("{pair:?}"));
                let expected: Vec<(Value, Value)> = expected
                    .into_iter()
                    .map(|n| (Value::Entity(dept.clone()), Value::UnsignedInt(n)))
                    .collect();
                assert_eq!(
                    values, expected,
                    "`{select}` over the department's candidates"
                );
            }
            Ok(())
        }
    }
}
