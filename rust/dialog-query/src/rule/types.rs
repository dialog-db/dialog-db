//! Type inference over a rule's premises.
//!
//! Every named variable a rule's positive premises mention places a
//! constraint on that variable's type: each slot it appears in claims
//! a kind (from the slot's schema), and the variable's rule-level
//! type is the unification of those claims.
//!
//! This module runs that inference using the [`Context`] from
//! [`crate::type_system::unifier`] and produces a [`TypeEnv`]:
//! a name-keyed map from each variable to its inferred type. The
//! planner consumes the env to rewrite each premise's variable
//! terms so they carry the inferred kinds at evaluation time.
//!
//! Untyped slots (those with no static `content_type`) contribute
//! `Primitive::ALL` ("any present value") regardless of their
//! requirement: a slot's `Requirement` speaks of *derivability*
//! (does the premise produce or demand the binding), never of
//! absence. Set-widening (admitting `Nothing`) is declared
//! exclusively through content types: a `OptionalAttributeQuery`'s value slot
//! or a concept's optional field.
//!
//! Negation premises do not contribute. They filter on existing
//! bindings rather than introducing them.

use crate::FormulaQuery;
use crate::Premise;
use crate::Proposition;
use crate::Requirement;
use crate::Term;
use crate::constraint::{Constraint, Equality};
use crate::corpus::{Type as ValueType, Value};
use crate::error::InferenceError;
use crate::formula::number::Numeric;
use crate::matching::reads_several;
use crate::negation::Negation;
use crate::pattern::Pattern;
use crate::planner::field_kind;
use crate::planner::fit::{self, Typed};
use crate::rule::deductive::rename::Rename;
use crate::selection::Unread;
use crate::type_system::Type as Kind;
use crate::type_system::shape::ValueShape;
use crate::type_system::unifier::{Context, Type as Inferred, UnifyError, VarId, lift};
use crate::type_system::{Among, Primitive};
use crate::types::Any;
use std::borrow::Cow;
use std::cell::OnceCell;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::slice::from_ref;
use std::sync::Arc;

mod read;
mod source;

use read::read_members;
pub use source::Source;

/// One narrowing step recorded during inference: `premise`
/// constrained `variable` to `to` (from `from`, or from nothing on
/// the variable's first contribution). The provenance behind
/// [`TypeEnv::explain`] — *which premise proved what* — and the
/// evidence the dead-optionality lint reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Narrowing {
    /// The variable whose kind changed.
    pub variable: String,
    /// The premise that narrowed it.
    pub premise: Source,
    /// The kind before this premise; `None` on first contribution.
    pub from: Option<Kind>,
    /// The kind after this premise.
    pub to: Kind,
}

/// The variables of a rule that its positive equalities tie.
#[derive(Default)]
struct Ties {
    /// Two that are of one type, whichever says it.
    both: Vec<(VarId, VarId)>,
    /// A variable, and one that reads its value as a float
    /// ([`Primitive::FRACTIONAL`]): the first says what the second is of and
    /// not the other way, so a value is not a float for being divided.
    read: Vec<(VarId, VarId)>,
}

/// The cells of one formula that share a scheme label: the numbers it is
/// computed of, and what it makes of them. The variables are typed by the
/// premises that read them; the scheme only types one that nothing else
/// does ([`TypeEnv::settle_schemes`]), so what it says does not follow the
/// order the premises are written in.
struct Scheme {
    /// The formula, which the narrowing it causes is explained by.
    premise: Source,
    /// The types the scheme ranges over.
    bound: Primitive,
    /// The variables the formula is computed of.
    operands: Vec<VarId>,
    /// The variables it makes in the type of the operands.
    results: Vec<VarId>,
    /// The variables it makes in that type read as a number that may be
    /// negative: a natural minus a natural is an integer.
    signed: Vec<VarId>,
    /// The numbers written into it.
    literals: Vec<Literal>,
    /// The variables among them whose read may find nothing, which meet
    /// what is beside them in one number type only, as they meet another
    /// read.
    missing: Vec<VarId>,
    /// The operands that may be below zero whatever the premises read, and
    /// what one is of beside a natural ([`TypeEnv::below_zero`]).
    below: HashMap<VarId, Below>,
}

/// What an operand that may be below zero is of beside a natural, where no
/// read says (#1079).
#[derive(Debug, Clone, Copy, PartialEq)]
enum Below {
    /// An integer: tied to `-1`, or made with one, or a difference.
    Integer,
    /// Left open: made of numbers written out alone, `3 - 1` or `1 - 3`,
    /// whose value and not whose type says whether it is a natural.
    Open,
}

/// A number written into a formula's cell.
struct Literal {
    /// The cell.
    slot: String,
    /// The number.
    value: Numeric,
    /// Whether the cell is what the formula makes.
    made: bool,
    /// Whether the cell is the signed image of the scheme.
    signed: bool,
}

/// A dead-optionality finding: a premise declared the variable
/// optional (its slot admits `Nothing`), but the rule's other
/// premises require it present, so no result can ever carry it as
/// `Absent` — the declared optionality is unreachable. Not an
/// error (the rule is sound; the optional lookup is demoted to a
/// scalar scan), but almost certainly not what the author meant.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeadOptionality {
    /// The variable declared optional.
    pub variable: String,
    /// Display form of the premise that declared the optionality.
    pub declared_in: String,
    /// Display form of the premise that pinned the variable
    /// present, when one narrowing step is identifiable.
    pub required_by: Option<String>,
}

/// Inferred types for every named variable referenced by a rule's
/// positive premises.
///
/// Built by [`TypeEnv::infer`] during planning. The planner uses
/// the result to narrow each premise's variable terms so they
/// carry rule-level kinds at evaluation time. Also carried on
/// [`AnalyzedRule`](super::AnalyzedRule) (wrapped in an `Arc`) for
/// later phases that want type-by-variable lookups.
///
/// Alongside the final kinds, inference records its *provenance*:
/// every step where a premise changed a variable's kind
/// ([`Self::narrowings`]) and every declared optionality no result
/// can exercise ([`Self::dead_optionality`]). [`Self::explain`]
/// renders both as a human-readable account.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TypeEnv {
    by_name: HashMap<String, Kind>,
    narrowings: Vec<Narrowing>,
    dead_optionality: Vec<DeadOptionality>,
    /// The variables a positive equality ties to a constant, directly or
    /// through others, each with what a value equal to it may be of
    /// ([`Self::tied`]).
    tied: HashMap<String, Kind>,
    /// The slots that hold values of their type whatever the body binds,
    /// where the body is one that is known of.
    typed_slots: Typed,
    /// Whether a variable the head requires was taken as present though only
    /// a record's optional member binds it (see [`Self::infer_requiring`]).
    relaxed: bool,
    /// The variables whose reads read a number in more than one way
    /// ([`Self::reads_apart`]).
    apart: HashSet<String>,
    /// The variables the head reads through a sized number type apart from
    /// the body, each with that type ([`Self::concluded`]).
    concluded: BTreeMap<String, Kind>,
    /// The layers the body reads in and nothing reads ([`Self::unread`]).
    unread: Unread,
}

/// The order inference visits the slots of a premise in. A schema holds
/// them in a map whose order differs from one process to the next.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Slots {
    /// As the schema holds them.
    AsHeld,
    /// By name.
    ByName,
}

impl Slots {
    /// `slots`, in this order.
    fn of<K: Ord, T>(self, slots: impl Iterator<Item = (K, T)>) -> impl Iterator<Item = (K, T)> {
        let (held, named) = match self {
            Slots::AsHeld => (Some(slots), None),
            Slots::ByName => (None, Some(slots.collect::<BTreeMap<K, T>>())),
        };
        held.into_iter()
            .flatten()
            .chain(named.into_iter().flatten())
    }
}

/// How many shapes within one another are read into the type of a variable
/// ([`TypeEnv::tie_to_shapes`]), where each is written as a variable of its
/// own. One deeper is of its kind, and of any members.
const SHAPES_WITHIN: usize = 32;

/// How many leaves of a value the shapes of a variable look at beyond those
/// its rule writes ([`TypeEnv::tie_to_shapes`]). A rule that uses one shape in
/// many places of others needs more than it writes; no rule may make a read
/// take a time that doubles with each of its premises.
const SHAPE_CHECKS: usize = 1024;

/// The variables `equalities` set equal to each other, by each of them.
fn same_variable<'a>(equalities: &[&'a Equality]) -> HashMap<&'a str, Vec<&'a str>> {
    let mut beside: HashMap<&str, Vec<&str>> = HashMap::new();
    for equality in equalities {
        if let (Some(a), Some(b)) = (equality.this.name(), equality.is.name()) {
            beside.entry(a).or_default().push(b);
            beside.entry(b).or_default().push(a);
        }
    }
    let mut groups: HashMap<&str, Vec<&str>> = HashMap::new();
    for start in beside.keys() {
        if groups.contains_key(start) {
            continue;
        }
        let mut group = vec![*start];
        let mut seen = HashSet::from([*start]);
        let mut next = 0;
        while let Some(name) = group.get(next).copied() {
            next += 1;
            group.extend(beside[name].iter().filter(|name| seen.insert(**name)));
        }
        for name in &group {
            groups.insert(name, group.clone());
        }
    }
    groups
}

impl TypeEnv {
    /// Empty environment: no variables inferred.
    pub fn new() -> Self {
        Self::default()
    }

    /// Build a `TypeEnv` by walking the given plan steps. For each
    /// named variable mentioned by any positive premise's slots,
    /// unify the slot kinds and record the resulting type.
    ///
    /// Returns `Err` if any variable's kind is contradictory across
    /// slots (e.g. `?x` is `String` in one premise and `Entity` in
    /// another). The variable name is returned with the error so
    /// the caller can surface a useful diagnostic.
    pub fn infer(premises: &[Premise]) -> Result<Self, InferenceError> {
        Self::infer_for(premises, &[])
    }

    /// [`Self::infer`] for the body of a rule whose head declares
    /// `head`: each head field's type and the body variable of the
    /// same name. A numeric field narrows a variable the body left
    /// open to what the field holds (an open number feeding a natural
    /// field is a natural, so the scan feeding it reads naturals), as
    /// the formula-schemes note has a demanded type flow back into the
    /// body. A variable the body has already typed is left as it is:
    /// whether the field reads it is the analyzer's head check, which
    /// says why not.
    pub fn infer_for(
        premises: &[Premise],
        head: &[(String, Kind)],
    ) -> Result<Self, InferenceError> {
        Self::infer_requiring(premises, head, &|_| false, false)
    }

    /// [`Self::infer_for`] for a head that concludes nothing without the
    /// variables `required`. One of them that only a record's optional
    /// member binds is present where another member requires it, so the
    /// rule concludes from the rows that hold it.
    ///
    /// With `decimals`, a sized head reads what a read of `decimal:` or
    /// `number:` binds apart from the body, as it does what a concept read of
    /// `float:` binds ([`Self::concluded_apart`]).
    ///
    /// A rule stored before such a head was refused where it is written is
    /// read so (see [`Self::relaxed`]).
    pub(crate) fn infer_requiring(
        premises: &[Premise],
        head: &[(String, Kind)],
        required: &dyn Fn(&str) -> bool,
        decimals: bool,
    ) -> Result<Self, InferenceError> {
        Self::infer_by(premises, head, required, decimals, Slots::AsHeld)
            // Two slots of one premise may each conflict, and the refusal
            // says the first visited, so a rule refused is inferred again
            // with each premise's slots by name: one rule is refused with
            // one message in every process. A rule accepted pays nothing.
            .or_else(|_| Self::infer_by(premises, head, required, decimals, Slots::ByName))
    }

    fn infer_by(
        premises: &[Premise],
        head: &[(String, Kind)],
        required: &dyn Fn(&str) -> bool,
        decimals: bool,
        slots: Slots,
    ) -> Result<Self, InferenceError> {
        let mut ctx = Context::new();
        let mut narrowings: Vec<Narrowing> = Vec::new();
        // Running per-variable kinds, diffed after each premise to
        // attribute narrowing steps to the premise that caused them.
        let mut current: HashMap<String, Kind> = HashMap::new();
        // The first premise to declare each variable optional (a
        // slot whose content type admits `Nothing`) — the lint's
        // evidence of *declared* optionality.
        let mut widened: Vec<(String, Source)> = Vec::new();
        // The formulas over a number type of their operands' own, settled
        // once every premise has contributed (see [`Self::settle_schemes`]).
        let mut schemes: Vec<Scheme> = Vec::new();
        // Variables tied by positive equalities (`?a = ?b`), settled once
        // every premise has contributed so premise order never decides
        // which side narrows the other.
        let mut equalities = Ties::default();
        // Variables a positive equality ties to a constant, with the kind
        // the constant is of, settled once every premise has contributed
        // (see [`Self::settle_constants`]).
        let mut constants: Vec<(VarId, Primitive)> = Vec::new();
        // Those of them that are whole numbers below zero.
        let mut negative: Vec<VarId> = Vec::new();
        // The variables a pattern makes hold composites: what an equality
        // sets equal to a map or a list, a rest and a run.
        // Checked once every premise has contributed (see
        // [`Self::check_records`]).
        let mut records: Vec<String> = Vec::new();
        // The variables a premise declares optional, a slot whose content
        // type admits `Nothing`, less those a premise reads out of a record:
        // a member of a map that is built keeps their optionality, and
        // introduces none of its own.
        // Worked out once, where a pattern first needs it.
        let mut optional: Option<HashSet<String>> = None;
        let mut relaxed = false;
        // The variables a read whose whole value may be missing binds: each
        // read of them meets the others in one number type only, whichever
        // comes first. Dialog-DB reads such a read through the type of the
        // read beside it, so across number types it would match through
        // that type's lens and not by value.
        let missing = Self::missing_reads(premises);
        // The variables a read gives as they are stored, in whatever number
        // type that is.
        let mut stored: Vec<VarId> = Vec::new();

        for premise in premises {
            // Negation premises don't contribute; they filter on
            // bindings rather than introducing them.
            let Premise::Assert(proposition) = premise else {
                continue;
            };

            // Formula premises may declare *schemes*: cells sharing a
            // label share one bounded type variable, instantiated
            // fresh per use of the formula. That linkage (and the
            // contribution of constant arguments, which narrow the
            // scheme) is expressed against the formula's cells
            // directly, so formulas take this arm instead of the
            // generic schema walk below.
            if let Proposition::Formula(formula) = proposition {
                Self::infer_formula(&mut ctx, premise, formula, &mut schemes, &missing, slots)?;
                Self::record_narrowings(&mut ctx, premise, &mut current, &mut narrowings);
                continue;
            }

            let schema = premise.schema();
            let params = premise.parameters();

            for (slot_name, field) in slots.of(schema.iter()) {
                let Some((param, shape)) = params.slot(slot_name) else {
                    continue;
                };
                // A slot holding a map or a list of terms is
                // typed by its shape and its leaves, not as the
                // variable standing for the whole.
                if let Some(pattern) = shape {
                    let optional = optional.get_or_insert_with(|| {
                        Self::declared_optional(premises, required, &mut relaxed)
                    });
                    Self::infer_shape(
                        &mut ctx,
                        pattern,
                        field.content_type(),
                        &mut records,
                        optional,
                        &missing,
                    )?;
                    continue;
                }
                let Some(var_name) = param.name() else {
                    continue;
                };
                // An untyped slot constrains the variable to "any
                // present value" regardless of its requirement.
                // `Requirement::Optional` means *derivable* (the
                // premise produces the binding rather than demanding
                // it); derivability is not absence. Set-widening
                // (admitting `Nothing`) is declared exclusively
                // through content types: a `OptionalAttributeQuery`'s value slot
                // or a concept's optional field.
                let slot_kind: Kind = match field.content_type() {
                    Some(t) => t.clone(),
                    // Two variables set equal hold one value, or both are
                    // missing: the equality requires neither. What does,
                    // another premise or the head, reaches both where the
                    // equalities are settled.
                    None if Self::set_equal(premise).is_some() && !required(var_name) => {
                        Kind::from(Primitive::ALL).optional()
                    }
                    None => Kind::from(Primitive::ALL),
                };
                // An equality lets its variables be missing and declares
                // none of them optional.
                if slot_kind.is_optional()
                    && Self::set_equal(premise).is_none()
                    && !widened.iter().any(|(name, _)| name == var_name)
                {
                    widened.push((var_name.to_string(), Source::from(premise)));
                }
                let var = ctx.var_for_name(var_name);
                if Self::reads_facts(proposition)
                    && slot_kind.primitive_part().includes(Primitive::NUMBERS)
                {
                    stored.push(var);
                }
                let unified = if missing.contains(var_name) {
                    ctx.unify(&lift(&slot_kind), &Inferred::Variable(var))
                } else {
                    ctx.unify_values(&lift(&slot_kind), &Inferred::Variable(var))
                };
                if let Err(reason) = unified {
                    return Err(InferenceError::Conflict {
                        variable: var_name.to_string(),
                        reason: reason.to_string(),
                    });
                }
            }

            // A variable an equality sets equal to a map
            // or a list holds a record, in every row that passes it.
            // Two variables set equal share one type, so a narrowing on
            // either side reaches the other in every premise order.
            if let Proposition::Constraint(Constraint::Equality(equality)) = proposition {
                for (shape, other) in [
                    (&equality.this, &equality.is),
                    (&equality.is, &equality.this),
                ] {
                    if shape.is_composite()
                        && let Some(name) = other.name()
                    {
                        records.push(name.to_string());
                    }
                }
                if let (Pattern::Term(this), Pattern::Term(is)) = (&equality.this, &equality.is)
                    && let (Some(a), Some(b)) = (this.name(), is.name())
                    && a != b
                {
                    let va = ctx.var_for_name(a);
                    let vb = ctx.var_for_name(b);
                    match (Self::reads_as_float(this), Self::reads_as_float(is)) {
                        (false, false) => equalities.both.push((va, vb)),
                        (true, false) => equalities.read.push((vb, va)),
                        (false, true) => equalities.read.push((va, vb)),
                        (true, true) => {}
                    }
                }
                for (side, other) in [
                    (&equality.this, &equality.is),
                    (&equality.is, &equality.this),
                ] {
                    if let (Pattern::Term(side), Pattern::Term(Term::Constant(value))) =
                        (side, other)
                        && let Some(name) = side.name()
                    {
                        let var = ctx.var_for_name(name);
                        constants.push((var, Self::kin(value)));
                        if Numeric::try_from(value.clone()).is_ok_and(Self::is_below_zero) {
                            negative.push(var);
                        }
                    }
                }
            }

            Self::record_narrowings(&mut ctx, premise, &mut current, &mut narrowings);
        }

        // A read of any number gives it as it is stored, so what a formula
        // makes is compared with it and does not say what it is read as.
        for scheme in &mut schemes {
            for made in [&mut scheme.results, &mut scheme.signed] {
                made.retain(|var| {
                    !stored.contains(var) || Self::number(&Self::held(&ctx, *var)).is_some()
                });
            }
        }
        // What a formula makes is of the type that formula computes in, and
        // not of that of a number it is later computed with, so such an
        // operand waits for its own: `?m + ?d` of a natural `?m` and a
        // difference `?d` is one of integers.
        let made = Self::below_zero(&mut schemes, &equalities.both, &negative);
        Self::type_tied_operands(
            &mut ctx,
            &schemes,
            &equalities.both,
            &made,
            &mut current,
            &mut narrowings,
        );
        let mut settle = |ctx: &mut Context, waiting: &[(VarId, VarId)]| {
            Self::settle_schemes(ctx, &schemes, waiting, &mut current, &mut narrowings);
            Self::settle_equalities(
                ctx,
                &equalities,
                &schemes,
                waiting,
                &mut current,
                &mut narrowings,
            );
        };
        // What a formula makes of a variable read as a float has the size of
        // that variable, which another formula or an `=` may give it, so
        // these are settled first.
        if !made.is_empty() {
            let waiting: Vec<_> = equalities.read.iter().copied().chain(made).collect();
            settle(&mut ctx, &waiting);
        }
        if !equalities.read.is_empty() {
            settle(&mut ctx, &equalities.read);
        }
        settle(&mut ctx, &[]);
        Self::check_records(&mut ctx, &records)?;

        let named: HashMap<String, VarId> = ctx
            .named_vars()
            .map(|(name, var)| (name.clone(), *var))
            .collect();
        let mut concluded = Self::concluded_apart(premises, head, required, decimals);
        for (field, declared) in head {
            let Some(var) = named.get(field) else {
                continue;
            };
            // Read through its type once the body holds, and within it as the
            // number it is.
            let declared = &match concluded.contains_key(field) {
                true => declared.reading_every_number(),
                false => declared.clone(),
            };
            let open = match ctx.resolve(&Inferred::Variable(*var)) {
                Inferred::Static(kind) => kind,
                Inferred::Variable(root) => Kind::from(ctx.constraint(root)),
            };
            // An open variable is narrowed to what the head field
            // holds: a rule concludes no value the field does not read.
            // A number head narrows through its declared type, whose
            // band is what gives it a reading of an open numeric
            // variable; any other head narrows to its primitive types,
            // its refinements (a prefix, a listing) are left to the
            // values themselves. The variable keeps its optionality
            // either way; the required-head check judges that
            // separately.
            let primitive = declared.clone().required().primitive_part();
            let declared = if primitive.intersect(Primitive::NUMBERS) == Some(primitive) {
                declared.clone()
            } else {
                Kind::from(primitive)
            };
            let target = if open.is_optional() {
                declared.optional()
            } else {
                declared.required()
            };
            let membership = open.primitive_part();
            // A sized head keeps its type's value of whatever number the
            // body binds, none past a
            // sized integer's range: a number variable the body typed
            // already (read from a wider field, a formula's result) also
            // reads through the head's view, so the rule concludes or
            // writes the value a read of the field reads, and nothing a
            // read of it would not.
            let viewed = target
                .sized_view()
                .filter(|view| open.sized_view() != Some(*view))
                .is_some()
                && membership.intersect(Primitive::NUMERIC) == Some(membership);
            if !viewed
                && (membership == target.primitive_part()
                    || !membership.includes(target.primitive_part()))
            {
                continue;
            }
            if let Err(reason) = ctx.unify(&Inferred::Variable(*var), &Inferred::Static(target)) {
                return Err(InferenceError::Conflict {
                    variable: field.clone(),
                    reason: reason.to_string(),
                });
            }
            let narrowed = Self::resolve(&ctx, *var);
            narrowings.push(Narrowing {
                variable: field.clone(),
                premise: Source::Head(field.clone()),
                from: current.get(field).cloned(),
                to: narrowed.clone(),
            });
            current.insert(field.clone(), narrowed);
        }
        Self::settle_schemes(&mut ctx, &schemes, &[], &mut current, &mut narrowings);
        Self::settle_equalities(
            &mut ctx,
            &equalities,
            &schemes,
            &[],
            &mut current,
            &mut narrowings,
        );
        // Last, so a type the head gives has reached every variable tied to
        // its own: a constant narrows what the types leave open, and
        // conflicts with none.
        if !constants.is_empty() {
            Self::settle_constants(&mut ctx, &constants);
            Self::settle_equalities(
                &mut ctx,
                &equalities,
                &schemes,
                &[],
                &mut current,
                &mut narrowings,
            );
        }
        Self::check_schemes(&ctx, &schemes)?;

        let tied = Self::tied_to_constants(&ctx, &constants, &equalities.both);
        let mut by_name = HashMap::new();
        for (name, var_id) in ctx.named_vars() {
            by_name.insert(name.clone(), Self::resolve(&ctx, *var_id));
        }
        concluded.retain(|field, _| {
            let held = by_name.get(field).map(Kind::primitive_part);
            held.is_some_and(|held| held.intersect(Primitive::NUMBERS).is_some())
        });

        // Dead optionality: declared optional, inferred required.
        // The premise to blame is the first one whose contribution
        // left the variable without the `Nothing` atom.
        let mut dead_optionality = Vec::new();
        for (variable, declared_in) in widened {
            let Some(kind) = by_name.get(&variable) else {
                continue;
            };
            if kind.is_optional() {
                continue;
            }
            let required_by = narrowings
                .iter()
                .find(|step| step.variable == variable && !step.to.is_optional())
                .map(|step| step.premise.to_string());
            dead_optionality.push(DeadOptionality {
                variable,
                declared_in: declared_in.to_string(),
                required_by,
            });
        }

        Self::check_written(premises, head)?;
        let mut types = Self {
            tied,
            typed_slots: Typed::default(),
            apart: Self::read_apart(Self::number_ways(premises, &[], true)),
            concluded,
            by_name,
            narrowings,
            dead_optionality,
            relaxed,
            unread: Unread::default(),
        };
        types.tie_to_shapes(premises);
        types.typed_slots = fit::typed(premises, &types.by_name);
        Ok(types)
    }

    /// Give each variable an equality sets equal to a map, a tuple or a list,
    /// written out or of terms, the shape of it ([`ValueShape`]), and each
    /// variable set equal to one of those the same. So a read of the variable
    /// elects among the values of that shape, as a read of a variable tied to
    /// a constant elects among those of its type. One whose type holds no
    /// value of the shape is left as it is: the equality holds of no row, and
    /// refuses none.
    fn tie_to_shapes(&mut self, premises: &[Premise]) {
        let equalities: Vec<&Equality> = premises
            .iter()
            .filter_map(|premise| match premise {
                Premise::Assert(Proposition::Constraint(Constraint::Equality(equality))) => {
                    Some(equality)
                }
                _ => None,
            })
            .collect();
        let holds_shape = |side: &Pattern| {
            side.is_composite()
                || matches!(side, Pattern::Term(Term::Constant(Value::Composite(_))))
        };
        let tying: Vec<&Equality> = equalities
            .iter()
            .copied()
            .filter(|equality| holds_shape(&equality.this) || holds_shape(&equality.is))
            .collect();
        if tying.is_empty() {
            return;
        }
        let holding = |side: &Pattern| match side {
            Pattern::Term(Term::Constant(Value::Composite(value))) => Pattern::holding(value),
            pattern => pattern.is_composite().then(|| pattern.clone()),
        };
        // A variable's shapes look at no more leaves of a value than the
        // rule writes, and [`SHAPE_CHECKS`]. What each pattern says is all
        // kept where the rule uses each once. A rule may use one many times
        // over, as two patterns that each hold a variable that is equal to
        // two more, and the leaves then double at each level: past the bound
        // a shape is read without those of its members, and a variable by
        // the first of its shapes, whatever order the premises are in.
        let most = tying
            .iter()
            .flat_map(|equality| [&equality.this, &equality.is])
            .filter_map(holding)
            .fold(SHAPE_CHECKS, |most, side| {
                most.saturating_add(ValueShape::of(&side).checks())
            });
        let groups = same_variable(&equalities);
        let alike = |name: &str| {
            groups
                .get(name)
                .and_then(|group| group.iter().min().copied())
        };
        // Where no shape holds a variable that is given one, the first round
        // says all there is to say.
        let given: HashSet<&str> = tying
            .iter()
            .flat_map(|equality| [equality.this.name(), equality.is.name()])
            .flatten()
            .flat_map(|name| {
                [name]
                    .into_iter()
                    .chain(groups.get(name).into_iter().flatten().copied())
            })
            .collect();
        let holds_given = tying
            .iter()
            .flat_map(|equality| [&equality.this, &equality.is])
            .filter(|side| side.is_composite())
            .flat_map(|side| side.terms())
            .any(|term| term.name().is_some_and(|name| given.contains(name)));
        let rounds = match holds_given {
            true => tying.len().min(SHAPES_WITHIN),
            false => 1,
        };
        let bare = (self.by_name.clone(), self.tied.clone());
        // A member may be a variable that is itself set equal to a shape, so
        // what a shape holds is known once those are: one more round for each
        // shape within another. A variable set equal to what holds it has no
        // value, and is typed as far as the rounds go.
        for round in 1..=rounds {
            let mut found: BTreeMap<String, BTreeSet<Arc<ValueShape>>> = BTreeMap::new();
            for equality in &tying {
                for (side, other) in [
                    (&equality.this, &equality.is),
                    (&equality.is, &equality.this),
                ] {
                    let (Some(pattern), Some(name)) = (holding(side), other.name()) else {
                        continue;
                    };
                    let shape = ValueShape::within(&Equality::typed_side(pattern, self), most);
                    let name = alike(name).unwrap_or(name).to_string();
                    found.entry(name).or_default().insert(Arc::new(shape));
                }
            }
            let (mut by_name, mut tied) = bare.clone();
            for (name, shapes) in found {
                let mut checks = 0_usize;
                let within = shapes.into_iter().take_while(|shape| {
                    checks = checks.saturating_add(shape.checks());
                    checks <= most
                });
                let among = Arc::new(Among::Shapes(within.collect()));
                let one = groups
                    .get(name.as_str())
                    .cloned()
                    .unwrap_or_else(|| vec![name.as_str()]);
                for name in one {
                    if let Some(kind) = by_name
                        .get(name)
                        .and_then(|kind| kind.clone().with_shapes(&among))
                    {
                        by_name.insert(name.to_string(), kind);
                    }
                    let held = tied.get(name).cloned();
                    let held = held.unwrap_or(Kind::from(Primitive::ALL));
                    if let Some(kind) = held.with_shapes(&among) {
                        tied.insert(name.to_string(), kind);
                    }
                }
            }
            let settled = round == rounds || by_name == self.by_name;
            self.by_name = by_name;
            self.tied = tied;
            if settled {
                break;
            }
        }
    }

    /// Whether a variable the head requires was taken as present though only
    /// a record's optional member binds it.
    pub(crate) fn relaxed(&self) -> bool {
        self.relaxed
    }

    /// Resolve a unifier variable to its current best kind: the
    /// static it resolved to, or its primitive constraint when no
    /// slot ever gave it a concrete shape.
    ///
    /// The kind is read as the number band reads it
    /// ([`Kind::normalized`]): an integer a comparison proved
    /// non-negative is a natural.
    fn resolve(ctx: &Context, var: VarId) -> Kind {
        match ctx.resolve(&Inferred::Variable(var)) {
            Inferred::Static(kind) => kind,
            Inferred::Variable(root) => Kind::from(ctx.constraint(root)),
        }
        .normalized()
    }

    /// The types a value equal to `value` may be of: its own, or for a
    /// number those of every number, as an equality compares two numbers by
    /// their value whatever types they are of.
    fn kin(value: &Value) -> Primitive {
        let own = Primitive::singleton(value.data_type());
        match own.intersect(Primitive::NUMBERS) {
            Some(_) => Primitive::NUMBERS,
            None => own,
        }
    }

    /// Each variable `constants` ties to a constant, or `equalities` tie to
    /// one so tied, with the types a value equal to the constant may be of
    /// ([`Self::kin`]). One tied to constants of different kinds is of
    /// neither: no row holds it.
    fn tied_to_constants(
        ctx: &Context,
        constants: &[(VarId, Primitive)],
        equalities: &[(VarId, VarId)],
    ) -> HashMap<String, Kind> {
        if constants.is_empty() {
            return HashMap::new();
        }
        let mut kin: HashMap<VarId, Option<Primitive>> = HashMap::new();
        let meet = |held: Option<Option<Primitive>>, with: Option<Primitive>| match held {
            Some(held) => held.zip(with).and_then(|(held, with)| held.intersect(with)),
            None => with,
        };
        for (var, own) in constants {
            let met = meet(kin.get(var).copied(), Some(*own));
            kin.insert(*var, met);
        }
        loop {
            let mut changed = false;
            for &(a, b) in equalities {
                for (from, to) in [(a, b), (b, a)] {
                    let Some(own) = kin.get(&from).copied() else {
                        continue;
                    };
                    let held = kin.get(&to).copied();
                    let met = meet(held, own);
                    if held != Some(met) {
                        kin.insert(to, met);
                        changed = true;
                    }
                }
            }
            if !changed {
                break;
            }
        }
        ctx.named_vars()
            .filter_map(|(name, var)| {
                let own = (*kin.get(var)?)?;
                Some((name.clone(), Kind::from(own)))
            })
            .collect()
    }

    /// Narrow each variable tied to a constant to what a value equal to it
    /// may be ([`Self::kin`]), so a read of the variable elects among those,
    /// as a read with the constant written in it does. A variable whose
    /// type holds some of them keeps only those, and may be missing where
    /// it might have been. One whose type holds none is left as it is: the
    /// equality holds of no row, and refuses none.
    fn settle_constants(ctx: &mut Context, constants: &[(VarId, Primitive)]) {
        for (var, kin) in constants {
            let open = match ctx.resolve(&Inferred::Variable(*var)) {
                Inferred::Static(kind) => kind,
                Inferred::Variable(root) => Kind::from(ctx.constraint(root)),
            };
            let membership = open.primitive_part();
            let Some(narrowed) = membership
                .intersect(*kin)
                .filter(|kept| *kept != membership)
            else {
                continue;
            };
            let target = match open.is_optional() {
                true => Kind::from(narrowed).optional(),
                false => Kind::from(narrowed),
            };
            // The target is of the types the variable holds, so the two
            // meet.
            let _ = ctx.unify(&Inferred::Variable(*var), &Inferred::Static(target));
        }
    }

    /// What `var` has been found to hold so far, as it was typed: an
    /// integer proven non-negative is an integer still.
    fn held(ctx: &Context, var: VarId) -> Kind {
        match ctx.resolve(&Inferred::Variable(var)) {
            Inferred::Static(kind) => kind,
            Inferred::Variable(root) => Kind::from(ctx.constraint(root)),
        }
        .required()
    }

    /// The one number type `kind` reads its numbers in, that of its view
    /// where it is sized, or `None` where it is still open.
    fn number(kind: &Kind) -> Option<ValueType> {
        match kind.sized_view() {
            Some(view) => Value::UnsignedInt(0)
                .viewed_as(view)
                .map(|zero| zero.data_type()),
            None => kind.primitive_part().as_singleton().filter(|one| {
                Primitive::singleton(*one)
                    .intersect(Primitive::NUMERIC)
                    .is_some()
            }),
        }
    }

    /// Where `number` stands among the number types, each of which holds
    /// the values of those before it.
    fn rank(number: ValueType) -> usize {
        match number {
            ValueType::UnsignedInt => 0,
            ValueType::SignedInt => 1,
            _ => 2,
        }
    }

    /// The number type `scheme` computes in where `number` is the widest its
    /// operands are read in: the integers where that is the naturals and a
    /// whole number that is no natural is written among the operands, as
    /// `-1` beside a natural (#1079). Every natural is an integer.
    fn computed(scheme: &Scheme, number: ValueType) -> ValueType {
        let negative = scheme.literals.iter().any(|literal| {
            let of = literal.value.admissible();
            !literal.made && !of.contains(number) && of.contains(ValueType::SignedInt)
        });
        match number {
            ValueType::UnsignedInt if negative => ValueType::SignedInt,
            number => number,
        }
    }

    /// Whether `number` is a whole number that is an integer and no natural.
    fn is_below_zero(number: Numeric) -> bool {
        let of = number.admissible();
        !of.contains(ValueType::UnsignedInt) && of.contains(ValueType::SignedInt)
    }

    /// The one variable that stands for all it is tied to by `equalities`, for
    /// each variable that is.
    fn standing(equalities: &[(VarId, VarId)]) -> HashMap<VarId, VarId> {
        // Each variable leads to one that stands for it, by any number of
        // steps, and the one that stands for all leads to itself. What is
        // passed on the way is led past the next, so the ways stay short.
        fn of(stands: &mut HashMap<VarId, VarId>, mut var: VarId) -> VarId {
            loop {
                let next = *stands.entry(var).or_insert(var);
                if next == var {
                    return var;
                }
                let after = stands.get(&next).copied().unwrap_or(next);
                stands.insert(var, after);
                var = after;
            }
        }
        let mut stands: HashMap<VarId, VarId> = HashMap::new();
        for (a, b) in equalities {
            let (kept, other) = (of(&mut stands, *a), of(&mut stands, *b));
            stands.insert(other, kept);
        }
        let tied: Vec<VarId> = stands.keys().copied().collect();
        for var in tied {
            let stand = of(&mut stands, var);
            stands.insert(var, stand);
        }
        stands
    }

    /// Give each operand of `schemes` that no read types the number type of a
    /// variable that `equalities` tie it to and a read does, before the numbers
    /// beside it give it theirs: `?d` of `(?d = ?i)` is an integer where `?i`
    /// is, and `?n + ?d` of a natural `?n` one of integers. An operand that a
    /// formula makes, one of `waiting`, is of the type it is computed in.
    ///
    /// Where the types read share none, the number is one of each, so it is of
    /// the narrowest.
    fn type_tied_operands(
        ctx: &mut Context,
        schemes: &[Scheme],
        equalities: &[(VarId, VarId)],
        waiting: &[(VarId, VarId)],
        current: &mut HashMap<String, Kind>,
        narrowings: &mut Vec<Narrowing>,
    ) {
        if schemes.is_empty() || equalities.is_empty() {
            return;
        }
        let stands = Self::standing(equalities);
        let mut names: Vec<(String, VarId)> = ctx
            .named_vars()
            .map(|(name, var)| (name.clone(), *var))
            .collect();
        names.sort_by(|(a, _), (b, _)| a.cmp(b));
        // The types read of each variable that stands, in the order of the
        // names that are.
        let mut read: HashMap<VarId, Vec<Kind>> = HashMap::new();
        for (_, var) in &names {
            let held = Self::held(ctx, *var);
            if let Some(stand) = stands.get(var)
                && Self::number(&held).is_some()
            {
                read.entry(*stand).or_default().push(held);
            }
        }
        for scheme in schemes {
            for var in &scheme.operands {
                let Some(kinds) = stands.get(var).and_then(|stand| read.get(stand)) else {
                    continue;
                };
                if Self::number(&Self::held(ctx, *var)).is_some()
                    || waiting.iter().any(|(made, _)| made == var)
                {
                    continue;
                }
                let (first, rest) = kinds.split_first().expect("a type that is read");
                let shared = rest
                    .iter()
                    .try_fold(first.clone(), |held, kind| Self::shared(&held, kind));
                let narrowest = || {
                    let rank = |kind: &&Kind| Self::number(kind).map(Self::rank);
                    kinds.iter().min_by_key(rank).cloned()
                };
                let Some(kind) = shared.or_else(narrowest) else {
                    continue;
                };
                // One that can hold no such number is told by the equality.
                if ctx
                    .unify_values(&Inferred::Variable(*var), &Inferred::Static(kind))
                    .is_err()
                {
                    continue;
                }
                let to = Self::resolve(ctx, *var);
                for (name, _) in names.iter().filter(|(_, named)| named == var) {
                    narrowings.push(Narrowing {
                        variable: name.clone(),
                        premise: scheme.premise.clone(),
                        from: current.insert(name.clone(), to.clone()),
                        to: to.clone(),
                    });
                }
            }
        }
    }

    /// Say of each operand of `schemes` whether it may be below zero for
    /// what makes it ([`Scheme::below`]), by the formulas that do, the
    /// `equalities` between variables and the ones tied to a `negative`
    /// constant. Returned are the operands a formula makes, each beside
    /// itself, as [`Self::settle_schemes`] waits for one.
    fn below_zero(
        schemes: &mut [Scheme],
        equalities: &[(VarId, VarId)],
        negative: &[VarId],
    ) -> Vec<(VarId, VarId)> {
        if schemes.is_empty() {
            return Vec::new();
        }
        let stands = Self::standing(equalities);
        let of = |var: &VarId| stands.get(var).copied().unwrap_or(*var);
        let mut below: HashMap<VarId, Below> = negative
            .iter()
            .map(|var| (of(var), Below::Integer))
            .collect();
        for (var, number) in Self::written(schemes) {
            if number == ValueType::SignedInt {
                below.entry(of(&var)).or_insert(Below::Open);
            }
        }
        loop {
            let mut changed = false;
            for scheme in schemes.iter() {
                let operands: Vec<Below> = scheme
                    .operands
                    .iter()
                    .filter_map(|var| below.get(&of(var)).copied())
                    .collect();
                let literal = scheme
                    .literals
                    .iter()
                    .any(|literal| !literal.made && Self::is_below_zero(literal.value));
                let made = match (operands.contains(&Below::Open), literal) {
                    (true, _) => Some(Below::Open),
                    (false, true) => Some(Below::Integer),
                    (false, false) => operands.first().copied(),
                };
                let results = scheme.results.iter().map(|var| (var, made));
                let signed = scheme.signed.iter();
                let signed = signed.map(|var| (var, made.or(Some(Below::Integer))));
                for (var, made) in results.chain(signed) {
                    // Open once is open, so this ends.
                    if let Some(made) = made
                        && !matches!(below.get(&of(var)), Some(held) if *held == made || *held == Below::Open)
                    {
                        below.insert(of(var), made);
                        changed = true;
                    }
                }
            }
            if !changed {
                break;
            }
        }
        let made: HashSet<VarId> = schemes
            .iter()
            .flat_map(|scheme| scheme.results.iter().chain(&scheme.signed))
            .map(of)
            .collect();
        let mut waiting = Vec::new();
        for scheme in schemes {
            for var in &scheme.operands {
                if let Some(held) = below.get(&of(var)) {
                    scheme.below.insert(*var, *held);
                }
                if made.contains(&of(var)) && !waiting.contains(&(*var, *var)) {
                    waiting.push((*var, *var));
                }
            }
        }
        waiting
    }

    /// Type every variable of `schemes` that nothing else types.
    ///
    /// An operand the premises read in one number type keeps it, as a
    /// formula computes with the numbers as they are read. One still open
    /// is of the type of the others, or else of that a read of the result
    /// asks for. A result is of the widest type among the operands, met by
    /// value with a read of it: a natural sum read as a float is a natural.
    ///
    /// Each round works out what every scheme says from the same types and
    /// applies all of it at once, so what is found does not follow the
    /// order of the premises.
    ///
    /// A scheme with an operand that `waiting` ties to a variable of no
    /// number type so far, or of one it does not have yet, says nothing yet.
    fn settle_schemes(
        ctx: &mut Context,
        schemes: &[Scheme],
        waiting: &[(VarId, VarId)],
        current: &mut HashMap<String, Kind>,
        narrowings: &mut Vec<Narrowing>,
    ) {
        if schemes.is_empty() {
            return;
        }
        let mut names: Vec<(String, VarId)> = ctx
            .named_vars()
            .map(|(name, var)| (name.clone(), *var))
            .collect();
        names.sort_by(|(a, _), (b, _)| a.cmp(b));
        loop {
            let mut found: HashMap<VarId, (Kind, &Source)> = HashMap::new();
            let open: HashSet<VarId> = waiting
                .iter()
                .filter(|(value, read)| {
                    let (value, read) = (Self::held(ctx, *value), Self::held(ctx, *read));
                    Self::number(&value).is_none()
                        || Self::shared(&value, &read).is_some_and(|shared| shared != read)
                })
                .map(|(_, read)| *read)
                .collect();
            for scheme in schemes {
                if scheme.operands.iter().any(|var| open.contains(var)) {
                    continue;
                }
                for (var, kind) in Self::proposed(ctx, scheme) {
                    let met = match found.get(&var) {
                        // Two that hold nothing in common are refused by
                        // the check of the schemes.
                        Some((met, by)) => (met.meet_values(&kind).unwrap_or(met.clone()), *by),
                        None => (kind, &scheme.premise),
                    };
                    found.insert(var, met);
                }
            }
            let mut changed = false;
            for (name, var) in &names {
                let Some((kind, premise)) = found.remove(var) else {
                    continue;
                };
                let before = Self::held(ctx, *var);
                // Only what narrows is taken, or this would not end: naturals
                // and floats, met with integers, are the integers in two
                // types where they were in one.
                if before
                    .meet_values(&kind)
                    .is_none_or(|met| met == before || !Self::narrows(&before, &met))
                {
                    continue;
                }
                // The two meet, so this conflicts with nothing.
                if ctx
                    .unify_values(&Inferred::Variable(*var), &Inferred::Static(kind))
                    .is_err()
                {
                    continue;
                }
                changed = true;
                let to = Self::resolve(ctx, *var);
                narrowings.push(Narrowing {
                    variable: name.clone(),
                    premise: premise.clone(),
                    from: current.insert(name.clone(), to.clone()),
                    to,
                });
            }
            if !changed {
                return;
            }
        }
    }

    /// Whether `met`, what `held` was met with something to, comes no later
    /// than it in the order typing narrows in: that of the widest number type
    /// one has and the other has not. A type taken away narrows, and so does
    /// one replaced by types of fewer numbers, an integer by a natural or a
    /// float by an integer and a natural.
    fn narrows(held: &Kind, met: &Kind) -> bool {
        let numbers = |kind: &Kind| {
            [
                ValueType::Decimal,
                ValueType::Float,
                ValueType::SignedInt,
                ValueType::UnsignedInt,
            ]
            .map(|number| kind.primitive_part().contains(number))
        };
        numbers(met) <= numbers(held)
    }

    /// What `scheme` says of its variables, from what they hold so far.
    fn proposed(ctx: &Context, scheme: &Scheme) -> Vec<(VarId, Kind)> {
        // What the numbers written among the operands may be.
        let open = scheme
            .literals
            .iter()
            .filter(|literal| !literal.signed)
            .try_fold(scheme.bound, |open, literal| {
                open.intersect(literal.value.admissible())
            })
            .unwrap_or(scheme.bound);
        let signed = |numbers: Primitive| {
            let whole = Primitive::singleton(ValueType::UnsignedInt)
                .union(Primitive::singleton(ValueType::SignedInt));
            let float = Primitive::singleton(ValueType::Float);
            match (numbers.intersect(whole), numbers.intersect(float)) {
                (Some(_), None) => Primitive::singleton(ValueType::SignedInt),
                (None, Some(_)) => float,
                _ => Primitive::SIGNED_NUMERIC,
            }
        };
        let read: Vec<Kind> = scheme
            .operands
            .iter()
            .map(|var| Self::held(ctx, *var).without_interval())
            .filter(|kind| Self::number(kind).is_some())
            .collect();
        // Of two as wide, the one that is not sized holds the other's.
        let widest = read
            .iter()
            .max_by_key(|kind| {
                (
                    Self::number(kind).map(Self::rank),
                    kind.sized_view().is_none(),
                )
            })
            .cloned();
        let of = match widest.clone() {
            Some(kind) => match Self::number(&kind) {
                Some(number) if kind.sized_view().is_some() => {
                    // A sized type is how its own numbers are read, and
                    // neither what is beside them nor what is made of them.
                    let fraction = scheme.literals.iter().any(|literal| {
                        !literal.made && !literal.value.admissible().contains(ValueType::SignedInt)
                    });
                    Kind::from(match fraction && Self::rank(number) < 2 {
                        true => ValueType::Float,
                        false => Self::computed(scheme, number),
                    })
                }
                Some(number) if Self::computed(scheme, number) != number => {
                    Kind::from(Self::computed(scheme, number))
                }
                _ => kind,
            },
            // No operand is of one type yet: a read of the result says
            // which, where the numbers written in may be of it.
            None => scheme
                .results
                .iter()
                .map(|var| Self::held(ctx, *var).without_interval())
                .filter(|kind| Self::number(kind).is_some())
                .filter_map(|kind| kind.intersect(&Kind::from(open)))
                .reduce(|a, b| a.meet_values(&b).unwrap_or(a))
                .unwrap_or_else(|| Kind::from(open)),
        };
        let mut proposed: Vec<(VarId, Kind)> = Vec::new();
        let open_one = |var: &VarId| Self::number(&Self::held(ctx, *var)).is_none();
        proposed.extend(
            scheme
                .operands
                .iter()
                .filter(|var| open_one(var))
                .filter_map(|var| {
                    let natural = Self::number(&of) == Some(ValueType::UnsignedInt);
                    match scheme.below.get(var).filter(|_| natural) {
                        Some(Below::Integer) => Some((*var, Kind::from(ValueType::SignedInt))),
                        Some(Below::Open) => None,
                        None => Some((*var, of.clone())),
                    }
                }),
        );
        if read.len() == scheme.operands.len() || widest.is_none() {
            let image = Kind::from(signed(of.primitive_part()));
            let results = scheme.results.iter().map(|var| (var, &of));
            let images = scheme.signed.iter().map(|var| (var, &image));
            proposed.extend(
                results
                    .chain(images)
                    // One read in a type of its own holds the numbers of
                    // that type that the formula makes.
                    .filter(|(var, made)| {
                        open_one(var)
                            || Self::number(made).is_some()
                                && made.sized_view().is_none()
                                && !scheme.missing.contains(var)
                    })
                    .map(|(var, made)| (*var, made.clone())),
            );
        }
        // A sized read says how far its numbers go and not in which type
        // they are held, so it is held in one the literals are of.
        for var in &scheme.operands {
            let held = Self::held(ctx, *var);
            if held.sized_view().is_some() && held.primitive_part().intersect(open).is_some() {
                proposed.push((*var, Kind::from(open)));
            }
        }
        proposed
    }

    /// The number type of each variable that is made of numbers written out
    /// alone, `1 + 2` or what that is computed into. Its type is open, as a
    /// number written out is of any type that holds it, and its value is
    /// the one those numbers are written in.
    fn written(schemes: &[Scheme]) -> HashMap<VarId, ValueType> {
        let mut written: HashMap<VarId, ValueType> = HashMap::new();
        loop {
            let before = written.len();
            for scheme in schemes {
                let numbers = scheme.literals.iter().filter(|literal| !literal.made);
                let of: Option<Vec<ValueType>> = numbers
                    .map(|literal| Some(Value::from(literal.value).data_type()))
                    .chain(scheme.operands.iter().map(|var| written.get(var).copied()))
                    .collect();
                let Some(widest) =
                    of.and_then(|of| of.into_iter().max_by_key(|of| Self::rank(*of)))
                else {
                    continue;
                };
                for var in &scheme.results {
                    written.entry(*var).or_insert(widest);
                }
                for var in &scheme.signed {
                    written.entry(*var).or_insert(match widest {
                        ValueType::UnsignedInt => ValueType::SignedInt,
                        of => of,
                    });
                }
            }
            if written.len() == before {
                return written;
            }
        }
    }

    /// Refuse a formula with a number written into it that is none of the
    /// type its operands are read in: `-1` beside a natural. The number
    /// takes the type of the row's operand, and has no form in it, so the
    /// formula would hold of no row.
    fn check_schemes(ctx: &Context, schemes: &[Scheme]) -> Result<(), InferenceError> {
        let mut named: Vec<(&String, &VarId)> = ctx.named_vars().collect();
        named.sort_by_key(|(name, _)| name.as_str());
        let called = |var: VarId| {
            named
                .iter()
                .find_map(|(name, id)| (**id == var).then_some(name.as_str()))
                .unwrap_or("_")
        };
        let conflict = |variable: &str, reason: String| {
            Err(InferenceError::Conflict {
                variable: variable.to_string(),
                reason,
            })
        };
        let written = Self::written(schemes);
        let mut refusals: Vec<(&str, String)> = Vec::new();
        for scheme in schemes {
            for var in &scheme.operands {
                let Some(number) = written.get(var) else {
                    continue;
                };
                let kind = Primitive::singleton(*number);
                for literal in scheme.literals.iter().filter(|literal| !literal.made) {
                    let of = literal.value.admissible();
                    let whole = *number == ValueType::UnsignedInt;
                    if of.intersect(kind).is_none() && !(whole && of.contains(ValueType::SignedInt))
                    {
                        refusals.push((
                            &literal.slot,
                            format!(
                                "`{}` is {}, and {} is made of numbers written as {}",
                                literal.value,
                                Kind::from(literal.value.admissible()),
                                called(*var),
                                Kind::from(kind),
                            ),
                        ));
                    }
                }
            }
            let read: Vec<(&str, ValueType, Kind)> = scheme
                .operands
                .iter()
                .filter_map(|var| {
                    let kind = Self::held(ctx, *var);
                    Some((called(*var), Self::number(&kind)?, kind))
                })
                .collect();
            let widest = read
                .iter()
                .max_by_key(|(_, number, _)| Self::rank(*number))
                .cloned();
            let image = |signed: bool, of: ValueType| match (signed, of) {
                (true, ValueType::UnsignedInt) => ValueType::SignedInt,
                _ => of,
            };
            for literal in &scheme.literals {
                let Some((name, number, kind)) = &widest else {
                    continue;
                };
                // A sized read may be held in several types, one of which
                // the number is of.
                let of = match kind.sized_view() {
                    Some(_) => kind.primitive_part(),
                    None => {
                        let computed = Self::computed(scheme, *number);
                        // What is left open may make a natural an integer.
                        let open = literal.made
                            && scheme.below.values().any(|below| *below == Below::Open);
                        Primitive::singleton(image(literal.signed || open, computed))
                    }
                };
                if literal.value.admissible().intersect(of).is_none() {
                    let whole = literal.value.admissible().contains(ValueType::SignedInt);
                    refusals.push((
                        &literal.slot,
                        format!(
                            "`{}` is {}, and {name} is read as {}: read {name} as {} to compute \
                             with both",
                            literal.value,
                            Kind::from(literal.value.admissible()),
                            Kind::from(*number),
                            if whole { "an integer" } else { "a float" },
                        ),
                    ));
                }
            }
            // A whole number and a float are not computed together, as what
            // they make can be rounded (R41 of the notation's requirements,
            // #1079). A sized read is of any type its numbers are held in.
            let whole = Primitive::singleton(ValueType::UnsignedInt)
                .union(Primitive::singleton(ValueType::SignedInt));
            for (name, number, kind) in &read {
                for (other, beside, held) in &read {
                    let (of, with) = (kind.primitive_part(), held.primitive_part());
                    if Self::rank(*number) < Self::rank(*beside)
                        && of.intersect(with).is_none()
                        && with.intersect(whole).is_none()
                    {
                        refusals.push((
                            name,
                            format!(
                                "{name} is read as {} and {other} as {}, which are not computed \
                                 together: read {name} as a float, or make {other} whole with \
                                 math/floor, math/round or math/truncate",
                                Kind::from(*number),
                                Kind::from(*beside)
                            ),
                        ));
                    }
                }
            }
            for var in &scheme.missing {
                let Some(number) = Self::number(&Self::held(ctx, *var)) else {
                    continue;
                };
                let made = widest.as_ref().map(|(_, of, _)| {
                    image(scheme.signed.contains(var), Self::computed(scheme, *of))
                });
                let beside = match scheme.operands.contains(var) {
                    true => read.iter().map(|(_, of, _)| *of).find(|of| *of != number),
                    false => made.filter(|of| *of != number),
                };
                if let Some(beside) = beside {
                    refusals.push((
                        called(*var),
                        format!(
                            "its read may find nothing, and is {} beside {}",
                            Kind::from(number),
                            Kind::from(beside)
                        ),
                    ));
                }
            }
        }
        // One rule is refused with one message, whatever its order.
        refusals.sort();
        match refusals.into_iter().next() {
            Some((variable, reason)) => conflict(variable, reason),
            None => Ok(()),
        }
    }

    /// Tie the types of variables linked by positive equalities: each
    /// connected component of `equalities` whose variables' resolved kinds
    /// have a non-empty intersection ([`Kind::intersect`]) narrows every
    /// variable in the component to that meet. Computing the meet over
    /// each whole component makes the result independent of premise order
    /// and of which side of `=` came first; a component whose sides have
    /// disjoint kinds (such as `natural:` compared with `integer:` or
    /// `float:`, which `Equality::holds` compares by value) is left as it
    /// is.
    ///
    /// What is only read as a float takes the type of what it reads where the
    /// two share one, and gives it none.
    ///
    /// This ends for every input. A round is followed by another only where
    /// it left a variable of another type, and that type is a meet of the one
    /// the variable was of, with those it is set equal to or with the one
    /// it reads: of fewer types, of narrower number types
    /// ([`Self::narrows`]), or refined further. Types are finitely many. A
    /// refinement is made of what the premises say: a bound of an interval is
    /// picked among theirs by a total order, and a set is a union or an
    /// intersection of theirs. So each of the variables, as many as the
    /// premises name, narrows finitely often. [`Self::settle_schemes`]
    /// narrows in the same order.
    fn settle_equalities(
        ctx: &mut Context,
        equalities: &Ties,
        schemes: &[Scheme],
        waiting: &[(VarId, VarId)],
        current: &mut HashMap<String, Kind>,
        narrowings: &mut Vec<Narrowing>,
    ) {
        if equalities.both.is_empty() && equalities.read.is_empty() {
            return;
        }
        let mut parent: HashMap<VarId, VarId> = HashMap::new();
        let find = |parent: &mut HashMap<VarId, VarId>, mut x: VarId| -> VarId {
            while let Some(&p) = parent.get(&x) {
                if p == x {
                    break;
                }
                x = p;
            }
            x
        };
        for &(a, b) in &equalities.both {
            parent.entry(a).or_insert(a);
            parent.entry(b).or_insert(b);
            let ra = find(&mut parent, a);
            let rb = find(&mut parent, b);
            if ra != rb {
                parent.insert(rb, ra);
            }
        }
        let mut components: HashMap<VarId, Vec<VarId>> = HashMap::new();
        let vars: Vec<VarId> = parent.keys().copied().collect();
        for v in vars {
            let root = find(&mut parent, v);
            components.entry(root).or_default().push(v);
        }

        loop {
            let mut changed = false;
            for &(value, read) in &equalities.read {
                let held = Self::resolve(ctx, read);
                if let Some(kind) = Self::shared(&Self::resolve(ctx, value).required(), &held)
                    && kind != held
                {
                    changed |= ctx.narrow(read, kind);
                }
            }
            for members in components.values() {
                let mut iter = members.iter().map(|&v| Self::resolve(ctx, v));
                let Some(first) = iter.next() else {
                    continue;
                };
                let Some(meet) = iter.try_fold(first, |acc, next| Self::shared(&acc, &next)) else {
                    continue;
                };
                for &v in members {
                    if Self::resolve(ctx, v) == meet {
                        continue;
                    }
                    changed |= ctx.narrow(v, meet.clone());
                }
            }
            if !changed {
                break;
            }
            Self::settle_schemes(ctx, schemes, waiting, current, narrowings);
        }
    }

    /// The two variables `premise` sets equal, where that is what it says.
    /// One that reads the other as a float ([`Self::reads_as_float`]) is an
    /// operand of a formula, which needs a value.
    fn set_equal(premise: &Premise) -> Option<(&str, &str)> {
        let Premise::Assert(Proposition::Constraint(Constraint::Equality(equality))) = premise
        else {
            return None;
        };
        match (&equality.this, &equality.is) {
            (Pattern::Term(this), Pattern::Term(is))
                if !Self::reads_as_float(this) && !Self::reads_as_float(is) =>
            {
                this.name().zip(is.name())
            }
            _ => None,
        }
    }

    /// Whether `term` is a variable that reads the value it is set equal to
    /// as a float ([`Primitive::FRACTIONAL`]).
    fn reads_as_float(term: &Term<Any>) -> bool {
        term.kind() == Some(Kind::Primitive(Primitive::FRACTIONAL))
    }

    /// What two variables set equal are both read as, or `None` where they
    /// are read apart, each through its own type.
    ///
    /// Two that may be missing and share no type of a value are equal where
    /// both are missing, or where they are one number, so they are read
    /// apart.
    ///
    /// A sized whole number is read from a number of any type, so what it
    /// shares with a type that holds floats and no whole number is a float
    /// read as a whole one, of which no value is. The two are read apart, as
    /// a `natural:` and a `float:` are, which share nothing: the quotient of
    /// a `natural:8` is the quotient of its number.
    fn shared(a: &Kind, b: &Kind) -> Option<Kind> {
        let whole = Primitive::singleton(ValueType::UnsignedInt)
            .union(Primitive::singleton(ValueType::SignedInt));
        let missing = Primitive::NOTHING;
        a.intersect(b).filter(|shared| {
            shared.primitive_part() != missing
                && (shared.sized_view().is_none()
                    || shared.primitive_part().intersect(whole).is_some())
        })
    }

    /// Whether `proposition` reads facts, of the store or deduced.
    fn reads_facts(proposition: &Proposition) -> bool {
        matches!(
            proposition,
            Proposition::Attribute(_) | Proposition::OptionalAttribute(_) | Proposition::Concept(_)
        )
    }

    /// The variables each positive equality of `premises` ties together.
    fn ties(premises: &[Premise]) -> impl Iterator<Item = (&str, &str)> {
        premises.iter().filter_map(|premise| match premise {
            Premise::Assert(Proposition::Constraint(Constraint::Equality(tie))) => {
                match (&tie.this, &tie.is) {
                    (Pattern::Term(this), Pattern::Term(is)) => this.name().zip(is.name()),
                    _ => None,
                }
            }
            _ => None,
        })
    }

    /// `name`, and the variables the equalities of `premises` tie it to.
    pub(crate) fn tied_names<'a>(premises: &'a [Premise], name: &'a str) -> HashSet<&'a str> {
        let ties: Vec<(&str, &str)> = Self::ties(premises).collect();
        let mut names = HashSet::from([name]);
        while let Some(name) =
            ties.iter().find_map(
                |(this, is)| match (names.contains(this), names.contains(is)) {
                    (true, false) => Some(*is),
                    (false, true) => Some(*this),
                    _ => None,
                },
            )
        {
            names.insert(name);
        }
        names
    }

    /// The variables of `head` in a field of a sized number type that the
    /// head reads apart from the body, each with the type
    /// ([`Self::concluded`]): all but two kinds.
    ///
    /// One a premise reads through that very type is what the type reads
    /// already. One that a single read binds and nothing else mentions is
    /// compared with nothing, so the read takes it through the type. In both,
    /// a value the head is asked for is one to look up where it is read.
    /// A concept read of a `float:` field is of neither: it gives none of its
    /// fractions to a type of whole numbers. With `decimals`, nor is a read
    /// through a number type that holds decimals.
    fn concluded_apart(
        premises: &[Premise],
        head: &[(String, Kind)],
        required: &dyn Fn(&str) -> bool,
        decimals: bool,
    ) -> BTreeMap<String, Kind> {
        let mut concluded: BTreeMap<String, Kind> = BTreeMap::new();
        let concludes = |name: &str| required(name) || head.iter().any(|(field, _)| field == name);
        let making = Self::made_for(premises, &concludes);
        let mut giving = Cow::Borrowed(premises);
        if !making.is_empty() {
            let mut at = 0..;
            let made = |at| making.iter().any(|(made, ..)| Some(*made) == at);
            giving.to_mut().retain(|_| !made(at.next()));
        }
        for (_, field, pattern) in making {
            let mut members = pattern.terms().into_iter();
            let read = members.any(|term| {
                let typed = term.name().zip(term.kind());
                typed.is_some_and(|(name, kind)| Self::meets_before(&giving, name, &kind))
            });
            if let Some(kind) = read.then(|| Kind::shaped(pattern)).flatten() {
                concluded.insert(field.to_string(), kind);
            }
        }
        for (field, declared) in head {
            let sized = declared.sized_view().is_some();
            if !sized && !Self::meets_before(&giving, field, declared) {
                continue;
            }
            // One written into two fields is read through both types.
            let kind = declared.clone().required();
            let kind = match concluded.get(field) {
                Some(other) => other.intersect(&kind).unwrap_or(kind),
                None => kind,
            };
            concluded.insert(field.clone(), kind);
        }
        if concluded.is_empty() {
            return concluded;
        }
        let reads = Self::number_reads(premises, &[]);
        let fractional = Self::read_as_fractions(premises, decimals);
        concluded.retain(|field, kind| {
            let names = Self::tied_names(premises, field);
            let ways = || names.iter().filter_map(|name| reads.get(*name)).flatten();
            if kind.sized_view().is_none() {
                return true;
            }
            let own = kind.number_reading();
            if ways().any(|way| Some(way) == own.as_ref()) {
                return false;
            }
            let mut mentions = 0;
            let mut read = false;
            for premise in premises {
                if Self::ties(from_ref(premise)).next().is_some() {
                    continue;
                }
                let parameters = premise.parameters();
                let leaves = parameters.leaves().filter_map(|term| term.name());
                let here = leaves.filter(|name| names.contains(name)).count();
                mentions += here;
                read |= here > 0
                    && matches!(premise, Premise::Assert(proposition) if Self::reads_facts(proposition));
            }
            let sized = ways().any(|way| way.sized_view().is_some());
            let fraction = names.iter().any(|name| fractional.contains(*name));
            mentions != 1 || !read || sized || fraction
        });
        concluded
    }

    /// The records and lists that `premises` make for the head alone, each by
    /// its place among them, its variable and what it is made of: an equality
    /// with a pattern of a variable that the head `concludes` and no other
    /// premise names. A number in the pattern is concluded, not read. A write
    /// that holds a pattern declares no type of its variable: the pattern has
    /// them.
    fn made_for<'a>(
        premises: &'a [Premise],
        concludes: &dyn Fn(&str) -> bool,
    ) -> Vec<(usize, &'a str, &'a Pattern)> {
        let made = |at: usize| {
            let Premise::Assert(Proposition::Constraint(Constraint::Equality(tie))) = &premises[at]
            else {
                return None;
            };
            let name = tie.this.as_term()?.name()?;
            if !tie.is.is_composite() || !concludes(name) {
                return None;
            }
            let mut others = (premises.iter().enumerate()).filter(|(other, _)| *other != at);
            let named = others.any(|(_, premise)| {
                let parameters = premise.parameters();
                parameters.leaves().any(|term| term.name() == Some(name))
            });
            (!named).then_some((at, name, &tie.is))
        };
        (0..premises.len()).filter_map(made).collect()
    }

    /// Whether more than one of `premises` gives the number that a head writes
    /// as `field`, of the type `declared` of no size, and one of them gives it
    /// as it is stored: they meet in that number, and the head's type sees it
    /// only once they have, with no say in whether they do (#1807). `3.5` read
    /// twice is `3` in an integer, and `3.5` beside `3` is nothing there. A read
    /// or a formula under `unless` is met with the others too.
    ///
    /// A number one premise alone gives is taken through the head's type where
    /// it is given, and so is one that all give in the way the head reads it.
    fn meets_before(premises: &[Premise], field: &str, declared: &Kind) -> bool {
        let Some(own) = declared.number_reading() else {
            return false;
        };
        let names = Self::tied_names(premises, field);
        let given: Vec<Kind> = premises
            .iter()
            .map(|premise| match premise {
                Premise::Assert(given) | Premise::Unless(Negation(given)) => given,
            })
            .flat_map(|given| Self::numbers_given(given, true))
            .filter(|(name, _)| names.contains(name.as_str()))
            .map(|(_, way)| way)
            .collect();
        given.len() > 1
            && given.iter().any(|way| !reads_several(way))
            && given.iter().chain([&own]).any(reads_several)
            && given.iter().any(|way| *way != own)
    }

    /// The variables a concept read of `premises` binds through `float:`, or
    /// with `decimals` one of either kind through a number type that holds
    /// decimals.
    fn read_as_fractions(premises: &[Premise], decimals: bool) -> HashSet<String> {
        let float = Primitive::from(ValueType::Float);
        let holds_decimals = |kind: &Kind| {
            let own = kind.primitive_part();
            decimals
                && kind.sized_view().is_none()
                && own.contains(ValueType::Decimal)
                && Primitive::NUMBERS.union(Primitive::NOTHING).includes(own)
        };
        let mut read = HashSet::new();
        for premise in premises {
            match premise {
                Premise::Assert(Proposition::Attribute(query)) => {
                    if let Some(name) = query.is().name()
                        && query.is().kind().as_ref().is_some_and(holds_decimals)
                    {
                        read.insert(name.to_string());
                    }
                }
                Premise::Assert(Proposition::Concept(query)) => {
                    for (field, term) in query.terms.iter() {
                        if let Some((name, kind)) =
                            term.name().zip(field_kind(&query.predicate, field))
                            && (holds_decimals(&kind)
                                || kind
                                    .number_reading()
                                    .is_some_and(|way| way.primitive_part() == float))
                        {
                            read.insert(name.to_string());
                        }
                    }
                }
                _ => {}
            }
        }
        read
    }

    /// The variables an optional attribute read of `premises` binds its
    /// value to, a read whose whole value may be missing
    /// (`OptionalAttributeQuery`). A negated premise types nothing.
    ///
    /// So does the read of an attribute concept such a read is rebuilt as
    /// where a rule derives the relation
    /// ([`DeductiveRule::reading_derived`](crate::DeductiveRule::reading_derived)):
    /// its operand is typed as one that may be missing. Typed otherwise, a
    /// rule accepted with the one could be refused with the other.
    fn missing_reads(premises: &[Premise]) -> HashSet<String> {
        premises
            .iter()
            .filter_map(|premise| match premise {
                Premise::Assert(Proposition::OptionalAttribute(read)) => {
                    read.is().name().map(str::to_string)
                }
                Premise::Assert(Proposition::Concept(read)) => {
                    let (field, _) = read.predicate.attribute_field()?;
                    let value = read.terms.get(field)?;
                    let may_be_missing = value.kind().is_some_and(|kind| kind.is_optional());
                    may_be_missing.then(|| value.name().map(str::to_string))?
                }
                _ => None,
            })
            .collect()
    }

    /// The ways the positive reads of `premises` read a number of each
    /// variable, each way once: a read that may be missing and a member of a
    /// record among the reads, and with the reads of a variable those of
    /// every one an equality ties to it. The type of a field of `head` is a
    /// way its variable is read too: what is concluded is read through it.
    fn number_reads(premises: &[Premise], head: &[(String, Kind)]) -> HashMap<String, Vec<Kind>> {
        Self::number_ways(premises, head, false)
    }

    /// Each number `premise` gives, as the variable it gives it to and the way
    /// it does: what it reads, and with `made` what a formula makes.
    fn numbers_given(premise: &Proposition, made: bool) -> Vec<(String, Kind)> {
        let mut given = Vec::new();
        let mut add = |name: Option<&str>, kind: Option<Kind>| {
            let way = match kind {
                Some(kind) => kind.number_reading(),
                None => Some(Kind::from(Primitive::NUMBERS)),
            };
            given.extend(name.map(str::to_string).zip(way));
        };
        match premise {
            Proposition::Attribute(query) => add(query.is().name(), query.is().kind()),
            Proposition::OptionalAttribute(query) => add(query.is().name(), query.is().kind()),
            Proposition::Concept(query) => {
                for (field, term) in query.terms.iter() {
                    if field != "this" {
                        add(term.name(), field_kind(&query.predicate, field));
                    }
                }
                for (_, shape) in query.terms.shapes() {
                    for term in shape.terms() {
                        add(term.name(), term.kind());
                    }
                }
            }
            Proposition::Formula(formula) if made => {
                let parameters = formula.parameters();
                for (name, cell) in formula.cells().iter() {
                    if matches!(cell.requirement(), Requirement::Optional) {
                        let term = parameters.get(name).and_then(Term::name);
                        add(term, cell.content_type().clone());
                    }
                }
            }
            // What is there, or the fallback, each as it is: a fold's count.
            Proposition::Constraint(Constraint::Coalesce(coalesce)) if made => {
                add(coalesce.is.name(), coalesce.is.kind());
            }
            // A member of a record is read where the record is taken
            // apart, by an equality of it with a pattern.
            Proposition::Constraint(Constraint::Equality(taken)) => {
                for side in [&taken.this, &taken.is] {
                    if side.is_composite() {
                        for term in side.terms() {
                            add(term.name(), term.kind());
                        }
                    }
                }
            }
            _ => {}
        }
        given
    }

    /// [`Self::number_reads`], and where `made` says so the types formulas of
    /// `premises` make their numbers in: what one makes is compared by value
    /// with a read of the variable, as another read is.
    fn number_ways(
        premises: &[Premise],
        head: &[(String, Kind)],
        made: bool,
    ) -> HashMap<String, Vec<Kind>> {
        let mut read: HashMap<String, Vec<Kind>> = HashMap::new();
        let of_head =
            (head.iter()).filter_map(|(field, kind)| Some((field.clone(), kind.number_reading()?)));
        let of_body = premises.iter().filter_map(|premise| match premise {
            Premise::Assert(given) => Some(Self::numbers_given(given, made)),
            Premise::Unless(_) => None,
        });
        for (name, way) in of_head.chain(of_body.flatten()) {
            let ways = read.entry(name).or_default();
            if !ways.contains(&way) {
                ways.push(way);
            }
        }
        let ties: Vec<(&str, &str)> = Self::ties(premises).collect();
        loop {
            let mut changed = false;
            for (this, is) in &ties {
                for (from, into) in [(this, is), (is, this)] {
                    for way in read.get(*from).cloned().unwrap_or_default() {
                        let ways = read.entry(into.to_string()).or_default();
                        if !ways.contains(&way) {
                            ways.push(way);
                            changed = true;
                        }
                    }
                }
            }
            if !changed {
                break;
            }
        }
        read
    }

    /// The variables that `reads` read a number of in more than one way.
    fn read_apart(mut reads: HashMap<String, Vec<Kind>>) -> HashSet<String> {
        reads.retain(|_, ways| ways.len() > 1 && ways.iter().any(reads_several));
        reads.into_keys().collect()
    }

    /// Refuse a positive equality of a variable with a number written out
    /// that a read of the variable does not hold: `?x = 1.5` where `?x` is
    /// read as a natural, or concluded into a natural field, or `?x = 300`
    /// where it is read as a `natural:8`. The body holds of nothing, whatever
    /// is stored (#1758). A read under `unless` does not count: a number it
    /// cannot hold makes it exclude nothing, and the body still holds.
    fn check_written(premises: &[Premise], head: &[(String, Kind)]) -> Result<(), InferenceError> {
        let written: Vec<(&str, &Value)> = premises
            .iter()
            .filter_map(|premise| {
                let Premise::Assert(Proposition::Constraint(Constraint::Equality(tie))) = premise
                else {
                    return None;
                };
                match (&tie.this, &tie.is) {
                    (Pattern::Term(Term::Constant(value)), Pattern::Term(side))
                    | (Pattern::Term(side), Pattern::Term(Term::Constant(value)))
                        if value.data_type().is_number() =>
                    {
                        side.name().zip(Some(value))
                    }
                    _ => None,
                }
            })
            .collect();
        if written.is_empty() {
            return Ok(());
        }
        let reads = Self::number_reads(premises, head);
        for (name, value) in written {
            let ways = reads.get(name).into_iter().flatten();
            if let Some(way) = ways.clone().find(|way| way.holds_written(value).is_none()) {
                let written = as_written(value);
                return Err(InferenceError::Conflict {
                    variable: name.to_string(),
                    reason: format!(
                        "it equals {written} and is read as {way}, which holds no {written}, so the \
                         premises hold of nothing"
                    ),
                });
            }
        }
        Ok(())
    }

    /// The variables a premise of `premises` binds in a slot whose
    /// content type admits `Nothing`: an optional attribute's value, a
    /// concept's optional field, or an optional member of a record a
    /// pattern reads ([`Pattern::optional_members`]). A variable the head
    /// has `required` is not optional for being such a member. A record that
    /// is read holds each member its pattern names with no type, so a
    /// variable that is such a member is not among them ([`read_members`]).
    /// One that an equality ties to any of these is. `relaxed` says whether there is one.
    fn declared_optional(
        premises: &[Premise],
        required: &dyn Fn(&str) -> bool,
        relaxed: &mut bool,
    ) -> HashSet<String> {
        let mut optional = HashSet::new();
        let mut members = HashSet::new();
        for premise in premises {
            let Premise::Assert(proposition) = premise else {
                continue;
            };
            if matches!(proposition, Proposition::Formula(_)) {
                continue;
            }
            let schema = premise.schema();
            let params = premise.parameters();
            for (slot_name, field) in schema.iter() {
                match params.slot(slot_name) {
                    Some((_, Some(pattern))) => pattern.optional_members(&mut members),
                    Some((param, None)) => {
                        if field.content_type().is_some_and(Kind::is_optional)
                            && let Some(name) = param.name()
                        {
                            optional.insert(name.to_string());
                        }
                    }
                    None => {}
                }
            }
        }
        let found = members.len();
        members.retain(|name| !required(name));
        *relaxed |= members.len() < found;
        optional.extend(members);
        if !optional.is_empty() {
            // One set equal to an optional variable is missing where it is.
            let tied: Vec<(&str, &str)> = premises.iter().filter_map(Self::set_equal).collect();
            while let Some(name) = tied.iter().find_map(|(this, is)| {
                match (optional.contains(*this), optional.contains(*is)) {
                    (true, false) => Some(is.to_string()),
                    (false, true) => Some(this.to_string()),
                    _ => None,
                }
            }) {
                optional.insert(name);
            }
            for name in read_members(premises) {
                optional.remove(&name);
            }
        }
        optional
    }

    /// Contribute a map or a list of terms standing in a slot
    /// of kind `slot`. The pattern's type follows from its shape and
    /// its leaves:
    ///
    /// - a value of the shape is a composite map or list, so the slot has
    ///   to read that shape, and one that reads only text is a conflict;
    /// - a leaf keeps the descriptor a term has: a variable written as
    ///   text is text wherever else the rule mentions it, and one
    ///   written with no type is any present value, or, as a member of
    ///   a map that is built, whose variable a premise declares
    ///   `optional`, any value or none;
    /// - a rest is a map and a run is a tuple or a list, so each is checked against
    ///   its corresponding composite shape.
    fn infer_shape(
        ctx: &mut Context,
        pattern: &Pattern,
        slot: Option<&Kind>,
        records: &mut Vec<String>,
        optional: &HashSet<String>,
        missing: &HashSet<String>,
    ) -> Result<(), InferenceError> {
        let shape_kind = match pattern {
            Pattern::Map(_) => ValueType::Map,
            Pattern::List(list) if list.is_tuple() => ValueType::Tuple,
            // A set is typed as a list is.
            Pattern::List(_) | Pattern::Set(_) => ValueType::List,
            Pattern::Term(_) => ValueType::Composite,
        };
        let shape = Inferred::Static(Kind::from(shape_kind));
        if let Some(slot) = slot
            && let Err(reason) = ctx.unify(&lift(&slot.clone().required()), &shape)
        {
            return Err(InferenceError::Conflict {
                variable: pattern.to_string(),
                reason: reason.to_string(),
            });
        }
        Self::infer_leaves(ctx, pattern, records, optional, missing)
    }

    fn infer_leaves(
        ctx: &mut Context,
        pattern: &Pattern,
        records: &mut Vec<String>,
        optional: &HashSet<String>,
        missing: &HashSet<String>,
    ) -> Result<(), InferenceError> {
        let leaf = |ctx: &mut Context, term: &Term<Any>| {
            let Some(name) = term.name() else {
                return Ok(());
            };
            let kind = term.kind().unwrap_or_else(|| Kind::from(Primitive::ALL));
            let var = ctx.var_for_name(name);
            let unified = if missing.contains(name) {
                ctx.unify(&lift(&kind), &Inferred::Variable(var))
            } else {
                ctx.unify_values(&lift(&kind), &Inferred::Variable(var))
            };
            unified
                .map(|_| ())
                .map_err(|reason| InferenceError::Conflict {
                    variable: name.to_string(),
                    reason: reason.to_string(),
                })
        };
        match pattern {
            Pattern::Term(term) => leaf(ctx, term),
            Pattern::Map(map) => {
                for (_, part) in map.entries() {
                    match part {
                        // A member of a map that declares no type, of a
                        // variable a premise declares optional, may be
                        // absent: a record is built without it where it
                        // is (see [`Pattern::build`]). The member keeps
                        // that optionality, and introduces none.
                        Pattern::Term(term)
                            if term.kind().is_none()
                                && term.name().is_some_and(|name| optional.contains(name)) =>
                        {
                            let Some(name) = term.name() else {
                                continue;
                            };
                            let var = ctx.var_for_name(name);
                            let kind = Kind::from(Primitive::ALL).optional();
                            ctx.unify(&lift(&kind), &Inferred::Variable(var)).map_err(
                                |reason| InferenceError::Conflict {
                                    variable: name.to_string(),
                                    reason: reason.to_string(),
                                },
                            )?;
                        }
                        _ => Self::infer_leaves(ctx, part, records, optional, missing)?,
                    }
                }
                Self::infer_remainder(ctx, map.rest(), records, leaf)
            }
            Pattern::List(list) => {
                for part in list.items() {
                    Self::infer_leaves(ctx, part, records, optional, missing)?;
                }
                match list.each() {
                    // Each variable of a pattern every item of the run
                    // matches holds a tuple, of what it took of each: it
                    // is checked as a run's variable is.
                    Some(each) => {
                        for term in each.terms() {
                            Self::infer_remainder(ctx, Some(term), records, leaf)?;
                        }
                    }
                    None => Self::infer_remainder(ctx, list.run(), records, leaf)?,
                }
                for part in list.after() {
                    Self::infer_leaves(ctx, part, records, optional, missing)?;
                }
                Ok(())
            }
            Pattern::Set(set) => {
                for part in set.parts() {
                    match part.is_run() {
                        false => {
                            Self::infer_leaves(ctx, part.pattern(), records, optional, missing)?
                        }
                        // Each variable of a run holds a collection:
                        // the set of the members a variable takes, or
                        // the tuple of what it took of each.
                        true => {
                            for term in part.pattern().terms() {
                                Self::infer_remainder(ctx, Some(term), records, leaf)?;
                            }
                        }
                    }
                }
                Ok(())
            }
        }
    }

    /// A rest or run variable holds a composite of the same shape.
    fn infer_remainder(
        ctx: &mut Context,
        remainder: Option<&Term<Any>>,
        records: &mut Vec<String>,
        leaf: impl Fn(&mut Context, &Term<Any>) -> Result<(), InferenceError>,
    ) -> Result<(), InferenceError> {
        let Some(term) = remainder else {
            return Ok(());
        };
        records.extend(term.name().map(String::from));
        leaf(ctx, term)
    }

    /// Refuse a rule in which a variable a pattern makes hold a
    /// composite cannot hold one, because another premise types it as something
    /// else: a rest that a sum adds to, or a field of text read into a
    /// map.
    ///
    /// The variable is checked and not narrowed. A variable narrowed to
    /// a kind is stamped with it wherever a concept premise binds it,
    /// and a concept field that declares no type then fails the query
    /// on the first value of another kind it yields, where a pattern is
    /// to drop that row.
    fn check_records(ctx: &mut Context, records: &[String]) -> Result<(), InferenceError> {
        let composite = Primitive::singleton(ValueType::Composite);
        for name in records {
            let var = ctx.var_for_name(name);
            let kind = Self::resolve(ctx, var);
            if kind.primitive_part().intersect(composite).is_none() {
                return Err(InferenceError::Conflict {
                    variable: name.clone(),
                    reason: format!(
                        "a pattern makes it hold a composite, and the rule's other premises make it \
                         {kind}"
                    ),
                });
            }
        }
        Ok(())
    }

    /// Diff every named variable's kind against the running
    /// snapshot and attribute each change to `premise`. Names are
    /// visited in sorted order so the recorded steps are
    /// deterministic.
    fn record_narrowings(
        ctx: &mut Context,
        premise: &Premise,
        current: &mut HashMap<String, Kind>,
        narrowings: &mut Vec<Narrowing>,
    ) {
        let source = OnceCell::new();
        ctx.each_moved(|ctx, name, var_id| {
            let kind = Self::resolve(ctx, var_id);
            let previous = current.get(name);
            if previous == Some(&kind) {
                return;
            }
            narrowings.push(Narrowing {
                variable: name.to_string(),
                premise: source.get_or_init(|| Source::from(premise)).clone(),
                from: previous.cloned(),
                to: kind.clone(),
            });
            current.insert(name.to_string(), kind);
        });
    }

    /// Contribute one formula premise to the unification context.
    ///
    /// A cell of a type of its own contributes it, met by value as a read
    /// is. A cell labeled with a scheme contributes only that it holds a
    /// number, and the scheme is left to be settled once every premise has
    /// contributed ([`Self::settle_schemes`]). A literal outside a cell's
    /// bound is a compile-time conflict.
    fn infer_formula(
        ctx: &mut Context,
        premise: &Premise,
        formula: &FormulaQuery,
        schemes: &mut Vec<Scheme>,
        missing: &HashSet<String>,
        slots: Slots,
    ) -> Result<(), InferenceError> {
        let params = formula.parameters();
        let mut labeled: BTreeMap<String, Scheme> = BTreeMap::new();

        for (slot_name, cell) in slots.of(formula.cells().iter()) {
            let Some(param) = params.get(slot_name) else {
                continue;
            };
            let bound = match cell.content_type() {
                Some(kind) => kind.clone(),
                None => Kind::from(Primitive::ALL),
            };
            let conflict = |reason: UnifyError| InferenceError::Conflict {
                variable: param.name().unwrap_or(slot_name).to_string(),
                reason: reason.to_string(),
            };
            let var = param.name().map(|name| ctx.var_for_name(name));
            if let Some(label) = cell.scheme_label() {
                let scheme = labeled.entry(label.to_string()).or_insert_with(|| Scheme {
                    premise: Source::from(premise),
                    bound: Primitive::NUMERIC,
                    operands: Vec::new(),
                    results: Vec::new(),
                    signed: Vec::new(),
                    literals: Vec::new(),
                    missing: Vec::new(),
                    below: HashMap::new(),
                });
                if !cell.is_signed() {
                    scheme.bound = bound.primitive_part();
                }
                let made = !matches!(cell.requirement(), Requirement::Required(_));
                if let Some(var) = var {
                    if param.name().is_some_and(|name| missing.contains(name)) {
                        scheme.missing.push(var);
                    }
                    match (cell.is_signed(), made) {
                        (true, _) => scheme.signed.push(var),
                        (false, true) => scheme.results.push(var),
                        (false, false) => scheme.operands.push(var),
                    }
                } else if let Term::Constant(value) = param
                    && let Some(value) = Numeric::literal(value)
                {
                    // A numeric constant is a polymorphic literal: `1` is
                    // of whichever type its scheme is, `1.5` a float. (At
                    // evaluation the literal adapts to the row's
                    // instantiation; data never does.)
                    ctx.unify(
                        &lift(&bound),
                        &Inferred::Static(Kind::from(value.admissible())),
                    )
                    .map_err(conflict)?;
                    scheme.literals.push(Literal {
                        slot: slot_name.to_string(),
                        value,
                        made,
                        signed: cell.is_signed(),
                    });
                    continue;
                }
            }
            let argument = match var {
                Some(var) => Inferred::Variable(var),
                None => match param.kind() {
                    Some(kind) => lift(&kind),
                    // A blank contributes nothing.
                    None => continue,
                },
            };
            let strict = param.name().is_none_or(|name| missing.contains(name));
            // What a scheme may be is a set of number types and no read in
            // one: what may be negative takes a natural's place too.
            let bound = match cell.scheme_label() {
                Some(_) if cell.is_signed() => Kind::from(Primitive::NUMERIC),
                _ => bound,
            };
            // The refusal is said of the cell and then of the argument, as
            // it is where the argument's other premise comes later.
            let refused = match &argument {
                Inferred::Variable(var) => UnifyError::ConstraintConflict {
                    left: bound.primitive_part(),
                    right: Self::held(ctx, *var).primitive_part(),
                },
                Inferred::Static(kind) => UnifyError::ConstraintConflict {
                    left: bound.primitive_part(),
                    right: kind.primitive_part(),
                },
            };
            match strict {
                true => ctx.unify(&lift(&bound), &argument),
                false => ctx.unify_values(&lift(&bound), &argument),
            }
            .map_err(|_| conflict(refused))?;
        }
        schemes.extend(labeled.into_values());
        Ok(())
    }

    /// Look up the inferred type for a variable by name.
    pub fn get(&self, name: &str) -> Option<&Kind> {
        self.by_name.get(name)
    }

    /// Whether two reads of the variable `name`, or of ones an equality ties
    /// to it, read a number in different ways: a `natural:` and a `float:`, a
    /// `natural:8` and a read of any number. Each reads it in its own way and
    /// they meet by value, so a stored `1.5` read as any number, or as a
    /// `float:`, is not the `1` a `natural:8` reads of it (#1081, #1759).
    pub(crate) fn reads_apart(&self, name: &str) -> bool {
        self.apart.contains(name)
    }

    /// The types a value of `name` may be of where a positive equality ties
    /// it to a constant, directly or through other variables: the
    /// constant's own, or every number's for a number. Unlike what a sibling
    /// premise types the variable as ([`Self::get`]), this is said of the
    /// value itself, so it holds within `unless` as outside it.
    pub fn tied(&self, name: &str) -> Option<&Kind> {
        self.tied.get(name)
    }

    /// The variables the head reads through a number type, each with that
    /// type, where the body does more with the number than read it once, and
    /// those it makes a record or a list of such a number for, each with the
    /// type of what it makes.
    /// The body compares numbers by value and is typed without the head's type:
    /// `0.5` is not the `0` a `natural:8` reads of it (#1785). So who
    /// concludes from a row of the body reads these through their types,
    /// which hold no row past their range.
    pub fn concluded(&self) -> impl Iterator<Item = (&str, &Kind)> {
        self.concluded.iter().map(|(name, kind)| (&**name, kind))
    }

    /// The type the head reads the variable `name` through, if it is one of
    /// [`concluded`](Self::concluded).
    pub fn concluded_as(&self, name: &str) -> Option<&Kind> {
        self.concluded.get(name)
    }

    /// Whether the head reads any variable so.
    pub(crate) fn concludes(&self) -> bool {
        !self.concluded.is_empty()
    }

    /// These types with the variables renamed as `names` says, for a body
    /// renamed so.
    pub(crate) fn renamed(&self, names: &BTreeMap<String, String>) -> Self {
        let mut types = self.clone();
        for (from, to) in names {
            for kinds in [&mut types.by_name, &mut types.tied] {
                if let Some(kind) = kinds.remove(from) {
                    kinds.insert(to.clone(), kind);
                }
            }
            if let Some(kind) = types.concluded.remove(from) {
                types.concluded.insert(to.clone(), kind);
            }
            if types.apart.remove(from) {
                types.apart.insert(to.clone());
            }
            if types.unread.contains(from) {
                let unread = types.unread.iter();
                types.unread = unread
                    .map(|name| if name == from { to } else { name }.clone())
                    .collect();
            }
        }
        types
    }

    /// The types of a body that is this one's with its variables renamed, all
    /// at once, as `names` says. The steps of
    /// [`explain`](Self::explain) name the variables so too, and show the
    /// premises as this body spells them.
    pub(crate) fn respelled(&self, names: &Rename) -> Self {
        let name = |of: &String| names.get(of).unwrap_or(of).clone();
        let kinds = |kinds: &HashMap<String, Kind>| {
            let kinds = kinds.iter();
            kinds.map(|(of, kind)| (name(of), kind.clone())).collect()
        };
        TypeEnv {
            by_name: kinds(&self.by_name),
            narrowings: (self.narrowings.iter())
                .map(|step| Narrowing {
                    variable: name(&step.variable),
                    ..step.clone()
                })
                .collect(),
            dead_optionality: (self.dead_optionality.iter())
                .map(|found| DeadOptionality {
                    variable: name(&found.variable),
                    ..found.clone()
                })
                .collect(),
            tied: kinds(&self.tied),
            typed_slots: (self.typed_slots.as_ref())
                .map(|slots| slots.iter().map(|slot| slot.renamed(names)).collect()),
            relaxed: self.relaxed,
            apart: self.apart.iter().map(name).collect(),
            concluded: (self.concluded.iter())
                .map(|(of, kind)| (name(of), kind.clone()))
                .collect(),
            unread: self.unread.iter().map(name).collect(),
        }
    }

    /// The variables a premise reads its layer by that neither another place
    /// of the body nor the head names, `?layer` of a read `:in ?layer` that is
    /// used nowhere else. The read finds what each layer holds, and rows that
    /// differ in such a variable alone are one to whatever reads the body.
    pub(crate) fn unread(&self) -> &Unread {
        &self.unread
    }

    /// Say which variables nothing reads ([`Self::unread`]).
    pub(crate) fn leave_unread(&mut self, unread: BTreeSet<String>) {
        self.unread = unread.into_iter().collect();
    }

    /// Record a variable's type directly, bypassing inference. Used
    /// by the analyzer for variables the *rule itself* defines
    /// rather than any premise — a reduce entry's output field — so
    /// downstream checks (the required-head optionality check in
    /// particular) see them through the same environment.
    pub fn insert(&mut self, name: impl Into<String>, kind: Kind) {
        self.by_name.insert(name.into(), kind);
    }

    /// The slots of the body that hold values of their type whatever it
    /// binds ([`fit`]).
    pub(crate) fn typed_slots(&self) -> &Typed {
        &self.typed_slots
    }

    /// The narrowing steps recorded during inference, in premise
    /// order: which premise constrained which variable, from what
    /// to what.
    pub fn narrowings(&self) -> &[Narrowing] {
        &self.narrowings
    }

    /// Declared optionality no result can exercise: variables some
    /// premise set-widened with `Nothing` that the rule's other
    /// premises require present. Sound, but worth surfacing — the
    /// author wrote an optional that always filters.
    pub fn dead_optionality(&self) -> &[DeadOptionality] {
        &self.dead_optionality
    }

    /// Render a human-readable account of the inference: every
    /// variable's final kind, the premises that narrowed it there,
    /// and any dead-optionality findings.
    ///
    /// ```text
    /// ?age: UnsignedInt
    ///   introduced as UnsignedInt|Nothing by person { age?: ?age }
    ///   narrowed to UnsignedInt by 5 = sum(?age, 1)
    /// warning: ?age is declared optional by person { age?: ?age }
    ///   but required by 5 = sum(?age, 1); rows lacking it are
    ///   excluded, no result carries it as Absent
    /// ```
    pub fn explain(&self) -> String {
        let mut lines = Vec::new();
        let mut names: Vec<&String> = self.by_name.keys().collect();
        names.sort();
        for name in names {
            lines.push(format!("?{name}: {}", self.by_name[name]));
            for step in self.narrowings.iter().filter(|step| &step.variable == name) {
                match &step.from {
                    None => lines.push(format!("  introduced as {} by {}", step.to, step.premise)),
                    Some(from) => lines.push(format!(
                        "  narrowed from {} to {} by {}",
                        from, step.to, step.premise
                    )),
                }
            }
        }
        for finding in &self.dead_optionality {
            let mut line = format!(
                "warning: ?{} is declared optional by {} but can never be Absent",
                finding.variable, finding.declared_in
            );
            if let Some(required_by) = &finding.required_by {
                line.push_str(&format!(
                    " (required by {}; rows lacking it are excluded)",
                    required_by
                ));
            }
            lines.push(line);
        }
        lines.join("\n")
    }

    /// Iterate over `(name, inferred kind)` pairs.
    pub fn iter(&self) -> impl Iterator<Item = (&String, &Kind)> {
        self.by_name.iter()
    }

    /// Number of variables inferred.
    pub fn len(&self) -> usize {
        self.by_name.len()
    }

    /// `true` if no variables were inferred.
    pub fn is_empty(&self) -> bool {
        self.by_name.is_empty()
    }
}

/// The number `value` as an author writes it, without the type it is spelled
/// with. A decimal prints as a power of a hundred, so one that a float is
/// spelled as is printed as that float.
fn as_written(value: &Value) -> String {
    if let Value::Decimal(decimal) = value {
        let spelled = decimal.to_f64().to_string();
        if spelled.parse().is_ok_and(|read| *decimal == read) {
            return spelled;
        }
    }
    let written = value.to_utf8();
    match written.split_once(':') {
        Some((_, number)) => number.to_string(),
        None => written,
    }
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::*;
    use crate::attribute::Relation;
    use crate::attribute::query::AttributeQuery;
    use crate::corpus::{Entity, Type as ValueType};
    use crate::error::TypeError;
    use crate::formula::Formula;
    use crate::formula::math::Sum;
    use crate::formula::string::Length;
    use crate::negation::Negation;
    use crate::optional::OptionalAttributeQuery;
    use crate::planner::Planner;
    use crate::types::Any;
    use crate::{
        AttributeDescriptor, Cardinality, ConceptDescriptor, ConceptFieldDescriptor, ConceptQuery,
        Environment, Parameters, Proposition, Term, Value, the,
    };
    use std::slice;

    /// A sum of `1.5` that makes text conflicts whichever slot is read
    /// first, and says another number type by which one was. The refusal
    /// is that of the slots by name, whatever order this process holds
    /// the formula's cells in.
    #[dialog_common::test]
    fn it_says_one_conflict_of_a_formula_in_every_process() -> anyhow::Result<()> {
        let mut parameters = Parameters::new();
        parameters.insert("of".to_string(), Term::<Any>::var("b"));
        parameters.insert("with".to_string(), Term::Constant(Value::from(1.5)));
        parameters.insert("is".to_string(), Term::<Any>::var("n"));
        let text = Premise::from(AttributeQuery::new(
            Term::from(the!("c/t")),
            Term::<Entity>::var("this"),
            Term::<String>::var("n").into(),
            Term::blank(),
            Some(Cardinality::One),
        ));
        let sum = Premise::Assert(Proposition::Formula(Sum::apply(parameters)?.into()));
        let expected = format!(
            "constraint conflict between {} and {}",
            Primitive::NUMERIC,
            Primitive::singleton(ValueType::String)
        );
        let refused = TypeEnv::infer(&[text, sum]);
        assert!(
            matches!(
                &refused,
                Err(InferenceError::Conflict { variable, reason })
                    if variable == "n" && *reason == expected
            ),
            "{refused:?}"
        );
        Ok(())
    }

    /// Helper: an optional (set-widening) binding for `?name`, a
    /// `OptionalAttributeQuery` left-join whose schema admits `Nothing` for the
    /// value slot.
    fn optional_name_premise(the: Term<Relation>) -> Premise {
        OptionalAttributeQuery::new(
            the,
            Term::<Entity>::var("this"),
            Term::<String>::var("name").into(),
            Term::blank(),
            Some(Cardinality::One),
        )
        .into()
    }

    /// Inference records its provenance: each premise's
    /// contribution to a variable's kind becomes a narrowing step
    /// naming the premise.
    #[dialog_common::test]
    fn it_records_narrowing_provenance() -> anyhow::Result<()> {
        let scan = AttributeQuery::new(
            Term::from(the!("misc/tag")),
            Term::<Entity>::var("this"),
            Term::var("tag"),
            Term::var("cause"),
            Some(Cardinality::One),
        );
        let predicate = Term::<Any>::var("tag").number();
        let premises = vec![scan.into(), predicate.clone()];

        let env = TypeEnv::infer(&premises)?;
        let steps: Vec<&Narrowing> = env
            .narrowings()
            .iter()
            .filter(|step| step.variable == "tag")
            .collect();
        assert_eq!(
            steps.len(),
            2,
            "introduced by the scan, narrowed by the predicate"
        );
        assert_eq!(steps[0].from, None, "first contribution has no prior kind");
        assert_eq!(
            steps[1].to.primitive_part(),
            Primitive::NUMERIC,
            "the predicate's step records the narrowed kind"
        );
        assert_eq!(
            steps[1].premise.to_string(),
            predicate.to_string(),
            "the step names the premise that narrowed"
        );
        assert!(
            env.explain().contains("?tag:"),
            "explain renders the variable's account"
        );
        Ok(())
    }

    /// A declared optionality the rule's other premises make
    /// unreachable is reported: the variable can never be Absent in
    /// any result.
    #[dialog_common::test]
    fn it_lints_dead_optionality() -> anyhow::Result<()> {
        let optional = optional_name_premise(Term::from(the!("person/nickname")));
        let scan: Premise = AttributeQuery::new(
            Term::from(the!("person/name")),
            Term::<Entity>::var("this"),
            Term::<String>::var("name").into(),
            Term::var("cause"),
            Some(Cardinality::One),
        )
        .into();

        // Alone, the optionality is live: no lint.
        let env = TypeEnv::infer(slice::from_ref(&optional))?;
        assert!(
            env.dead_optionality().is_empty(),
            "an optional nothing requires is live"
        );

        // A sibling scan requires ?name present: the optionality is
        // dead and the lint names both premises.
        let env = TypeEnv::infer(&[optional.clone(), scan.clone()])?;
        let findings = env.dead_optionality();
        assert_eq!(findings.len(), 1);
        assert_eq!(findings[0].variable, "name");
        assert_eq!(findings[0].declared_in, optional.to_string());
        assert_eq!(
            findings[0].required_by.as_deref(),
            Some(scan.to_string().as_str())
        );
        assert!(
            env.explain().contains("warning:"),
            "explain surfaces the finding"
        );
        Ok(())
    }

    /// A type predicate narrows its subject rule-wide: occurrence
    /// typing as a premise.
    #[dialog_common::test]
    fn it_narrows_variables_via_type_predicates() -> anyhow::Result<()> {
        let scan = AttributeQuery::new(
            Term::from(the!("misc/tag")),
            Term::<Entity>::var("this"),
            Term::var("tag"),
            Term::var("cause"),
            Some(Cardinality::One),
        );
        let premises = vec![scan.into(), Term::<Any>::var("tag").number()];

        let env = TypeEnv::infer(&premises)?;
        let kind = env.get("tag").expect("inferred");
        assert_eq!(
            kind.primitive_part(),
            Primitive::NUMERIC,
            "the predicate narrowed the scan variable"
        );
        Ok(())
    }

    /// One variable read through two fields of a concept that declare
    /// types with nothing in common is refused when the query is
    /// planned, before any row is read: no value is both a text and a
    /// natural. A field that declares no type refuses nothing here; a
    /// typed variable then reads the values of its type from it as rows
    /// arrive (`typed_read_tests`).
    #[dialog_common::test]
    fn it_refuses_one_variable_read_through_fields_of_two_types() {
        let field = |the, kind| {
            ConceptFieldDescriptor::required(AttributeDescriptor::new(
                the,
                "",
                Cardinality::One,
                Some(kind),
            ))
        };
        let concept = ConceptDescriptor::try_from(vec![
            (
                "name".to_string(),
                field(the!("person/name"), ValueType::String),
            ),
            (
                "age".to_string(),
                field(the!("person/age"), ValueType::UnsignedInt),
            ),
        ])
        .unwrap();
        let mut terms = Parameters::new();
        terms.insert("this".to_string(), Term::var("entity"));
        terms.insert("name".to_string(), Term::var("x"));
        terms.insert("age".to_string(), Term::var("x"));
        let premises = vec![Premise::Assert(Proposition::Concept(ConceptQuery {
            terms,
            predicate: concept,
        }))];

        let refused = Planner::from(premises)
            .plan(&Environment::new())
            .unwrap_err();
        assert!(
            matches!(&refused, TypeError::TypeInference { reason } if reason.contains("x")),
            "expected a type inference error naming ?x, got {refused:?}"
        );
    }

    /// Conflicting type predicates are a compile-time error.
    #[dialog_common::test]
    fn it_rejects_conflicting_type_predicates() {
        let premises = vec![Term::<Any>::var("x").text(), Term::<Any>::var("x").number()];
        assert!(
            TypeEnv::infer(&premises).is_err(),
            "text and number have an empty meet"
        );
    }

    /// A formula scheme links its cells: one bounded type variable
    /// per label, shared by every cell carrying it, instantiated
    /// fresh for this use of the formula.
    #[dialog_common::test]
    fn it_instantiates_formula_schemes() -> anyhow::Result<()> {
        let mut terms = Parameters::new();
        terms.insert("of".to_string(), Term::var("a"));
        terms.insert("with".to_string(), Term::var("b"));
        terms.insert("is".to_string(), Term::var("c"));
        let premises = vec![Premise::Assert(Proposition::Formula(
            Sum::apply(terms)?.into(),
        ))];

        let env = TypeEnv::infer(&premises)?;
        for var in ["a", "b", "c"] {
            let kind = env.get(var).expect("inferred");
            assert_eq!(
                kind.primitive_part(),
                Primitive::NUMERIC,
                "{var} is bounded by the scheme"
            );
        }
        Ok(())
    }

    /// An *integer* literal is polymorphic: it fits every numeric
    /// type losslessly, so it does not pin the scheme — the linked
    /// variables stay bounded NUMERIC and the row's data decides.
    #[dialog_common::test]
    fn it_keeps_schemes_open_for_integer_literals() -> anyhow::Result<()> {
        let mut terms = Parameters::new();
        terms.insert("of".to_string(), Term::var("a"));
        terms.insert(
            "with".to_string(),
            Term::<Any>::Constant(Value::UnsignedInt(1)),
        );
        terms.insert("is".to_string(), Term::var("c"));
        let premises = vec![Premise::Assert(Proposition::Formula(
            Sum::apply(terms)?.into(),
        ))];

        let env = TypeEnv::infer(&premises)?;
        for var in ["a", "c"] {
            let kind = env.get(var).expect("inferred");
            assert_eq!(
                kind.primitive_part(),
                Primitive::NUMERIC,
                "the integer literal must not pin {var}"
            );
        }
        Ok(())
    }

    /// A constant argument narrows the scheme it instantiates: a
    /// float literal makes every linked cell Float.
    #[dialog_common::test]
    fn it_narrows_schemes_by_constant_arguments() -> anyhow::Result<()> {
        let mut terms = Parameters::new();
        terms.insert("of".to_string(), Term::var("a"));
        terms.insert("with".to_string(), Term::<Any>::Constant(Value::Float(1.5)));
        terms.insert("is".to_string(), Term::var("c"));
        let premises = vec![Premise::Assert(Proposition::Formula(
            Sum::apply(terms)?.into(),
        ))];

        let env = TypeEnv::infer(&premises)?;
        for var in ["a", "c"] {
            let kind = env.get(var).expect("inferred");
            assert_eq!(
                kind.as_value_type(),
                Some(ValueType::Float),
                "the literal narrowed {var} through the scheme"
            );
        }
        Ok(())
    }

    /// A typed slot kind flows into the variable's inferred type.
    #[dialog_common::test]
    fn it_records_inferred_kind_for_typed_slot() {
        let typed_name: Term<Any> = Term::<String>::var("name").into();
        let premises = vec![
            AttributeQuery::new(
                Term::from(the!("person/name")),
                Term::<Entity>::var("this"),
                typed_name,
                Term::var("cause"),
                Some(Cardinality::One),
            )
            .into(),
        ];
        let env = TypeEnv::infer(&premises).unwrap();
        let name_kind = env.get("name").expect("name inferred");
        assert_eq!(name_kind.as_value_type(), Some(ValueType::String));
    }

    /// A variable bound only by optional slots keeps the `Nothing`
    /// bit in its inferred type.
    #[dialog_common::test]
    fn it_preserves_nothing_when_only_optional_bindings_exist() {
        let premises = vec![optional_name_premise(Term::from(the!("person/name")))];
        let env = TypeEnv::infer(&premises).unwrap();
        let name_kind = env.get("name").expect("name inferred");
        assert!(
            name_kind.is_optional(),
            "single optional binding leaves Nothing in the inferred type"
        );
    }

    /// A record's optional member declares its variable optional as an
    /// optional field does, so a record built of it may lack the member,
    /// in either order of the premises; a variable the head requires stays
    /// present.
    #[dialog_common::test]
    fn it_widens_a_variable_an_optional_member_of_a_record_binds() -> anyhow::Result<()> {
        let record = |name: &str, member: Term<Any>| -> anyhow::Result<Premise> {
            let whole = Pattern::Term(Term::var(name));
            Ok(whole.is(Pattern::map([("y".to_string(), member)])?))
        };
        let read = record("read", Term::<Option<String>>::var("y").into())?;
        let built = record("built", Term::var("y"))?;
        for premises in [[read.clone(), built.clone()], [built, read]] {
            let env = TypeEnv::infer(&premises)?;
            assert!(env.get("y").expect("y inferred").is_optional());
            let env = TypeEnv::infer_requiring(&premises, &[], &|name| name == "y", false)?;
            assert!(!env.get("y").expect("y inferred").is_optional());
        }
        Ok(())
    }

    /// Derivability is not absence: a variable bound only by an
    /// *untyped derivable* slot (a concept field with no declared
    /// type) infers "any present value": no `Nothing` bit. Only
    /// set-widened content types introduce absence.
    #[dialog_common::test]
    fn it_does_not_widen_untyped_derivable_slots() {
        let concept = ConceptDescriptor::try_from(vec![(
            "tag",
            AttributeDescriptor::new(the!("misc/tag"), "", Cardinality::One, None),
        )])
        .unwrap();
        let mut terms = Parameters::new();
        terms.insert("this".to_string(), Term::var("entity"));
        terms.insert("tag".to_string(), Term::var("tag"));
        let premises = vec![Premise::Assert(Proposition::Concept(ConceptQuery {
            terms,
            predicate: concept,
        }))];

        let env = TypeEnv::infer(&premises).unwrap();
        let tag_kind = env.get("tag").expect("tag inferred");
        assert!(
            !tag_kind.is_optional(),
            "an untyped derivable slot must not admit Nothing"
        );
    }

    /// The concept boundary declares set-widening: a variable bound
    /// by a concept's *optional* field admits `Nothing` in the
    /// consuming rule's TypeEnv, while a required sibling stays
    /// present-only.
    #[dialog_common::test]
    fn it_widens_variables_bound_by_concept_optional_fields() {
        let concept = ConceptDescriptor::try_from(vec![
            (
                "title".to_string(),
                ConceptFieldDescriptor::required(AttributeDescriptor::new(
                    the!("person/title"),
                    "",
                    Cardinality::One,
                    Some(ValueType::String),
                )),
            ),
            (
                "nickname".to_string(),
                ConceptFieldDescriptor::optional(AttributeDescriptor::new(
                    the!("person/nickname"),
                    "",
                    Cardinality::One,
                    Some(ValueType::String),
                )),
            ),
        ])
        .unwrap();
        let mut terms = Parameters::new();
        terms.insert("this".to_string(), Term::var("entity"));
        terms.insert("title".to_string(), Term::var("title"));
        terms.insert("nickname".to_string(), Term::var("nick"));
        let premises = vec![Premise::Assert(Proposition::Concept(ConceptQuery {
            terms,
            predicate: concept,
        }))];

        let env = TypeEnv::infer(&premises).unwrap();
        assert!(
            env.get("nick").expect("nick inferred").is_optional(),
            "the optional field widens the consuming variable"
        );
        assert!(
            !env.get("title").expect("title inferred").is_optional(),
            "the required field stays present-only"
        );
    }

    /// A variable bound by both an optional and a required slot has
    /// `Nothing` removed by the intersection: the required slot
    /// wins.
    #[dialog_common::test]
    fn it_strips_nothing_when_a_required_binding_also_exists() {
        let typed_name: Term<Any> = Term::<String>::var("name").into();
        let premises = vec![
            optional_name_premise(Term::from(the!("person/nickname"))),
            AttributeQuery::new(
                Term::from(the!("person/name")),
                Term::<Entity>::var("this"),
                typed_name,
                Term::var("cause2"),
                Some(Cardinality::One),
            )
            .into(),
        ];
        let env = TypeEnv::infer(&premises).unwrap();
        let name_kind = env.get("name").expect("name inferred");
        assert!(
            !name_kind.is_optional(),
            "Required + Optional bindings strip Nothing from the inferred type"
        );
        assert_eq!(name_kind.as_value_type(), Some(ValueType::String));
    }

    /// Three premises, all referencing `?name`: two optional, one
    /// required. The required one alone is enough to strip
    /// `Nothing` from the inferred type. Verifies that
    /// inference is *intersection*, not union.
    #[dialog_common::test]
    fn it_strips_nothing_when_any_premise_is_required() {
        let opt_a: Term<Any> = Term::<Option<String>>::var("name").into();
        let opt_b: Term<Any> = Term::<Option<String>>::var("name").into();
        let req: Term<Any> = Term::<String>::var("name").into();
        let premises = vec![
            AttributeQuery::new(
                Term::from(the!("person/nickname")),
                Term::<Entity>::var("this"),
                opt_a,
                Term::var("c1"),
                Some(Cardinality::One),
            )
            .into(),
            AttributeQuery::new(
                Term::from(the!("person/alias")),
                Term::<Entity>::var("this"),
                opt_b,
                Term::var("c2"),
                Some(Cardinality::One),
            )
            .into(),
            AttributeQuery::new(
                Term::from(the!("person/name")),
                Term::<Entity>::var("this"),
                req,
                Term::var("c3"),
                Some(Cardinality::One),
            )
            .into(),
        ];
        let env = TypeEnv::infer(&premises).unwrap();
        let name_kind = env.get("name").expect("name inferred");
        assert!(
            !name_kind.is_optional(),
            "a single required binding among many optional ones strips Nothing"
        );
        assert_eq!(name_kind.as_value_type(), Some(ValueType::String));
    }

    /// Negation premises don't contribute to inference. A
    /// negation that mentions `?x` with kind `String` doesn't
    /// constrain the rule-level type of `?x`; the positive
    /// premise that binds `?x` is the sole contributor.
    #[dialog_common::test]
    fn it_ignores_negation_contributions_during_inference() {
        // Positive premise binds ?name optionally (a Maybe left-join).
        // Negation references ?name as Term<String> (non-optional).
        // If the negation contributed to inference, ?name's inferred
        // kind would be narrowed to String (no Nothing). But it
        // doesn't, so ?name stays set-widened.
        let strict_name: Term<Any> = Term::<String>::var("name").into();
        let neg_query = AttributeQuery::new(
            Term::from(the!("person/nickname")),
            Term::<Entity>::var("this"),
            strict_name,
            Term::blank(),
            Some(Cardinality::One),
        );
        let premises = vec![
            optional_name_premise(Term::from(the!("person/name"))),
            Premise::Unless(Negation(Proposition::Attribute(Box::new(neg_query)))),
        ];
        let env = TypeEnv::infer(&premises).unwrap();
        let name_kind = env.get("name").expect("name inferred");
        assert!(
            name_kind.is_optional(),
            "negation should not strip Nothing from `?name`'s inferred kind"
        );
    }

    /// An untyped variable a left join binds and a coalesce reads as
    /// its source stays set-widened: the coalesce reads absence, so it
    /// does not narrow its source to a present value. Were it to, the
    /// plan would demote the left join to a plain scan and the rows the
    /// fallback is for would never reach the coalesce.
    #[dialog_common::test]
    fn it_keeps_an_untyped_coalesce_source_set_widened() {
        use crate::constraint::{Coalesce, Constraint};
        let premises = vec![
            OptionalAttributeQuery::new(
                Term::from(the!("person/nickname")),
                Term::<Entity>::var("this"),
                Term::<Any>::var("nick"),
                Term::blank(),
                Some(Cardinality::One),
            )
            .into(),
            Premise::Assert(Proposition::Constraint(Constraint::Coalesce(
                Coalesce::new(
                    Term::<Any>::var("nick"),
                    Term::<Any>::constant("anonymous".to_string()),
                    Term::<Any>::var("display"),
                ),
            ))),
        ];
        let env = TypeEnv::infer(&premises).unwrap();
        assert!(
            env.get("nick").expect("nick inferred").is_optional(),
            "the coalesce must not strip Nothing from its untyped source"
        );
    }

    /// A variable used as `Term<String>` in one premise and as
    /// `Term<u32>` in another has no consistent type: inference
    /// must report a conflict rather than silently producing one
    /// or the other. The planner surfaces this as
    /// `TypeError::TypeInference`.
    #[dialog_common::test]
    fn it_rejects_planning_when_variable_kinds_disagree() {
        let as_string: Term<Any> = Term::<String>::var("x").into();
        let as_u32: Term<Any> = Term::<u32>::var("x").into();
        let premises = vec![
            AttributeQuery::new(
                Term::from(the!("thing/label")),
                Term::<Entity>::var("this"),
                as_string,
                Term::var("cause1"),
                Some(Cardinality::One),
            )
            .into(),
            AttributeQuery::new(
                Term::from(the!("thing/count")),
                Term::<Entity>::var("this"),
                as_u32,
                Term::var("cause2"),
                Some(Cardinality::One),
            )
            .into(),
        ];
        let err = Planner::from(premises)
            .plan(&Environment::new())
            .unwrap_err();
        match err {
            TypeError::TypeInference { reason } => {
                assert!(
                    reason.contains("x"),
                    "error mentions the conflicting variable name; got: {reason}"
                );
            }
            other => panic!("expected TypeInference, got {other:?}"),
        }
    }

    /// Positive `=` between two variables ties their inferred types in both
    /// directions and in every premise order, including transitively, while
    /// leaving disjoint number types (`natural:` and `float:`) at their own
    /// types for value-based equality.
    #[dialog_common::test]
    fn it_ties_variable_types_across_positive_equality_in_every_order() -> anyhow::Result<()> {
        use crate::constraint::{Constraint, Equality};

        let any_v: Premise = AttributeQuery::new(
            Term::from(the!("eq/any")),
            Term::<Entity>::var("p"),
            Term::<Any>::var("v"),
            Term::blank(),
            Some(Cardinality::One),
        )
        .into();
        let byte_w: Premise = AttributeQuery::new(
            Term::from(the!("eq/byte")),
            Term::<Entity>::var("q"),
            Term::<Any>::var("w").with_kind(Kind::from(ValueType::U8)),
            Term::blank(),
            Some(Cardinality::One),
        )
        .into();
        let eq_vw = Premise::Assert(Proposition::Constraint(Constraint::Equality(
            Equality::new(Term::<Any>::var("v"), Term::<Any>::var("w")),
        )));
        let eq_wv = Premise::Assert(Proposition::Constraint(Constraint::Equality(
            Equality::new(Term::<Any>::var("w"), Term::<Any>::var("v")),
        )));

        let byte_kind = Kind::from(ValueType::U8);
        for premises in [
            vec![any_v.clone(), byte_w.clone(), eq_vw.clone()],
            vec![any_v.clone(), eq_vw.clone(), byte_w.clone()],
            vec![byte_w.clone(), any_v.clone(), eq_vw.clone()],
            vec![byte_w.clone(), eq_vw.clone(), any_v.clone()],
            vec![eq_vw.clone(), any_v.clone(), byte_w.clone()],
            vec![eq_vw, byte_w.clone(), any_v.clone()],
            vec![byte_w.clone(), any_v.clone(), eq_wv.clone()],
            vec![eq_wv, byte_w.clone(), any_v.clone()],
        ] {
            let env = TypeEnv::infer(&premises)?;
            assert_eq!(env.get("v"), Some(&byte_kind));
            assert_eq!(env.get("w"), Some(&byte_kind));
        }

        // Transitive chain: `?v = ?u`, `?u = ?w`, `?w: natural:8`.
        let eq_vu = Premise::Assert(Proposition::Constraint(Constraint::Equality(
            Equality::new(Term::<Any>::var("v"), Term::<Any>::var("u")),
        )));
        let eq_uw = Premise::Assert(Proposition::Constraint(Constraint::Equality(
            Equality::new(Term::<Any>::var("u"), Term::<Any>::var("w")),
        )));
        let env = TypeEnv::infer(&[eq_vu, any_v, eq_uw, byte_w])?;
        assert_eq!(env.get("v"), Some(&byte_kind));
        assert_eq!(env.get("u"), Some(&byte_kind));
        assert_eq!(env.get("w"), Some(&byte_kind));

        // Disjoint number types stay at their own types (no false
        // conflict): `=` compares them by value (#1078), and a formula's
        // output tied to a read keeps the type it is computed in.
        let nat_a: Premise = AttributeQuery::new(
            Term::from(the!("eq/nat")),
            Term::<Entity>::var("p"),
            Term::<Any>::var("a").with_kind(Kind::from(ValueType::UnsignedInt)),
            Term::blank(),
            Some(Cardinality::One),
        )
        .into();
        let flt_b: Premise = AttributeQuery::new(
            Term::from(the!("eq/flt")),
            Term::<Entity>::var("q"),
            Term::<Any>::var("b").with_kind(Kind::from(ValueType::Float)),
            Term::blank(),
            Some(Cardinality::One),
        )
        .into();
        let eq_ab = Premise::Assert(Proposition::Constraint(Constraint::Equality(
            Equality::new(Term::<Any>::var("a"), Term::<Any>::var("b")),
        )));
        let env = TypeEnv::infer(&[nat_a, flt_b, eq_ab])?;
        assert_eq!(env.get("a"), Some(&Kind::from(ValueType::UnsignedInt)));
        assert_eq!(env.get("b"), Some(&Kind::from(ValueType::Float)));
        Ok(())
    }

    /// A read whose value may be missing meets another read of its
    /// variable in one number type only (#1078): Dialog-DB reads it
    /// through the other read's type, so a float fact that may be missing
    /// beside a natural read is refused, as a peer's rule of that shape is
    /// set aside rather than answered through the natural lens. Two reads
    /// that must hold meet at the natural.
    #[dialog_common::test]
    fn it_refuses_a_read_that_may_be_missing_across_number_types() {
        let natural = |var: &str| -> Premise {
            AttributeQuery::new(
                Term::from(the!("num/n")),
                Term::<Entity>::var("p"),
                Term::<Any>::var(var).with_kind(Kind::from(ValueType::UnsignedInt)),
                Term::blank(),
                Some(Cardinality::One),
            )
            .into()
        };
        let float_required: Premise = AttributeQuery::new(
            Term::from(the!("num/f")),
            Term::<Entity>::var("p"),
            Term::<Any>::var("x").with_kind(Kind::from(ValueType::Float)),
            Term::blank(),
            Some(Cardinality::One),
        )
        .into();
        let float_optional: Premise = OptionalAttributeQuery::new(
            Term::from(the!("num/f")),
            Term::<Entity>::var("p"),
            Term::<Any>::var("x").with_kind(Kind::from(ValueType::Float)),
            Term::blank(),
            Some(Cardinality::One),
        )
        .into();
        let env = TypeEnv::infer(&[natural("x"), float_required]).expect("meets");
        assert_eq!(env.get("x"), Some(&Kind::from(ValueType::UnsignedInt)));
        for premises in [
            vec![natural("x"), float_optional.clone()],
            vec![float_optional, natural("x")],
        ] {
            assert!(
                matches!(
                    TypeEnv::infer(&premises),
                    Err(InferenceError::Conflict { .. })
                ),
                "{premises:?}"
            );
        }
    }

    /// One variable stands for all that equalities tie together, and it is the
    /// one that following them in turn leaves, each giving way to the one
    /// before it.
    #[dialog_common::test]
    fn it_has_one_variable_stand_for_all_it_is_tied_to() {
        fn one_by_one(equalities: &[(VarId, VarId)]) -> HashMap<VarId, VarId> {
            let mut stands: HashMap<VarId, VarId> = HashMap::new();
            for (a, b) in equalities {
                let of = |var: &VarId| stands.get(var).copied().unwrap_or(*var);
                let (kept, other) = (of(a), of(b));
                stands.insert(*a, kept);
                stands.insert(*b, kept);
                for stand in stands.values_mut().filter(|stand| **stand == other) {
                    *stand = kept;
                }
            }
            stands
        }
        let mut ctx = Context::new();
        let vars: Vec<VarId> = (0..12).map(|_| ctx.fresh(Primitive::ALL)).collect();
        let mut seed = 7usize;
        let mut draw = |below: usize| {
            seed = seed.wrapping_mul(1_103_515_245).wrapping_add(12_345) & 0x7fff_ffff;
            (seed >> 8) % below
        };
        for _ in 0..500 {
            let equalities: Vec<_> = (0..draw(14))
                .map(|_| (vars[draw(12)], vars[draw(12)]))
                .collect();
            assert_eq!(
                TypeEnv::standing(&equalities),
                one_by_one(&equalities),
                "{equalities:?}"
            );
        }
    }

    /// What a formula makes of one type meets a read of its variable by
    /// value, as two reads do (#1440): a length and an integer or a float
    /// are a natural, in either order. A text and a length are no value, and
    /// a read that may be missing meets it in its own number type only.
    #[dialog_common::test]
    fn it_meets_a_formulas_result_by_value() -> anyhow::Result<()> {
        let mut parameters = Parameters::new();
        parameters.insert("of".to_string(), Term::<Any>::var("w"));
        parameters.insert("is".to_string(), Term::<Any>::var("x"));
        let length = Length::apply(parameters)?;
        let length = Premise::Assert(Proposition::Formula(length.into()));
        let query = |kind: ValueType| {
            AttributeQuery::new(
                Term::from(the!("num/n")),
                Term::<Entity>::var("p"),
                Term::<Any>::var("x").with_kind(Kind::from(kind)),
                Term::blank(),
                Some(Cardinality::One),
            )
        };
        let orders = |read: Premise| {
            [
                vec![length.clone(), read.clone()],
                vec![read, length.clone()],
            ]
        };
        for kind in [
            ValueType::UnsignedInt,
            ValueType::SignedInt,
            ValueType::Float,
        ] {
            for premises in orders(query(kind).into()) {
                let env = TypeEnv::infer(&premises)?;
                assert_eq!(env.get("x"), Some(&Kind::from(ValueType::UnsignedInt)));
            }
        }
        let optional = OptionalAttributeQuery::new(
            Term::from(the!("num/n")),
            Term::<Entity>::var("p"),
            Term::<Any>::var("x").with_kind(Kind::from(ValueType::SignedInt)),
            Term::blank(),
            Some(Cardinality::One),
        );
        for refused in [query(ValueType::String).into(), optional.into()] {
            for premises in orders(refused) {
                assert!(
                    matches!(
                        TypeEnv::infer(&premises),
                        Err(InferenceError::Conflict { .. })
                    ),
                    "{premises:?}"
                );
            }
        }
        Ok(())
    }
}
