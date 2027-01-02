//! Equality constraint between two terms
//!
//! Enforces that two terms must have equal values during query evaluation.
//! Supports bidirectional inference: if one term is bound, the other will be
//! inferred to have the same value.
//!
//! Either side may be a [`Pattern`]. A map or a list of terms is
//! bound when every variable inside it is, and is then the value it
//! builds. Where the other side is bound instead, the pattern takes that
//! value apart and binds the variables inside it.

use std::collections::HashSet;
use std::fmt;

use crate::corpus::{Composite, Type as ValueType};
use crate::pattern::{Made, Pattern};
use crate::rule::types::TypeEnv;
use crate::selection::Match;
use crate::type_system::{Primitive, Type as Kind};
use crate::types::Any;
use crate::unmade::ValueLimit;
pub use crate::{
    Binding, Cardinality, Environment, EvaluationError, Field, Parameters, Requirement, Schema,
    Selection, Term, Value, try_stream,
};
use dialog_common::ConditionalSend;
use std::fmt::Display;

/// Cost for evaluating an equality constraint (simple comparison operation)
const EQUALITY_COST: usize = 1;

/// Equality constraint between two terms.
///
/// This constraint ensures that two terms must have equal values during query evaluation.
/// It implements three key behaviors:
///
/// 1. **Filtering**: When both terms are already bound, the constraint filters out selection
///    where the values don't match.
///
/// 2. **Bidirectional Inference**: When only one term is bound, the constraint infers the
///    value of the unbound term from the bound one. This works in both directions.
///
/// 3. **Error on Unbound**: When neither term is bound, the constraint cannot be evaluated
///    and raises a `ConstraintViolation` error.
///
/// A side that is a map or a list of terms ([`Equality::between`])
/// is bound when every variable inside it is. Inferring it from the other
/// side takes the other side's value apart, and a value that is not of the
/// pattern's shape filters the match.
///
/// # Example
/// ```no_run
/// # use dialog_query::constraint::equality::Equality;
/// # use dialog_query::{Term, types::Any};
/// // x must equal y
/// let eq = Equality::new(Term::<Any>::var("x"), Term::<Any>::var("y"));
/// ```
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Equality {
    /// The left-hand parameter of the equality constraint
    pub this: Pattern,
    /// The right-hand parameter of the equality constraint
    pub is: Pattern,
    /// The variables after `...` in a tuple of it that another premise reads
    /// too ([`Self::meeting`]). Part of a plan, and never of what is stored.
    #[serde(skip)]
    pub meets: Vec<String>,
    /// The variables of the sets it makes of what other premises read, each of
    /// which it waits for ([`Self::making`]). Part of a plan, and never of
    /// what is stored.
    #[serde(skip)]
    pub waits: Vec<String>,
    /// The variables its sets take members into that may hold some of the
    /// constants written beside them too, and those constants
    /// ([`Self::holding`]). Part of a plan, and never of what is stored.
    #[serde(skip)]
    pub holds: Vec<(String, Vec<Value>)>,
}

/// The parameter that holds the variable at `at` of those an equality
/// [waits](Equality::waits) for.
fn waited(at: usize) -> String {
    format!("waits-{at}")
}

/// The kind a side of an equality has: a leaf's own, and any composite's
/// for a map, a tuple or a list, which is what a value of that shape is kept
/// as.
fn kind_of(side: &Pattern) -> Option<Kind> {
    match side {
        Pattern::Term(term) => term.kind(),
        _ => Some(Kind::from(ValueType::Composite)),
    }
}

/// The set whose members, in the order it keeps them, are the items of the
/// tuple `value`: what a tuple that gathers that set holds of it.
fn as_set(value: &Value) -> Option<Value> {
    let Value::Composite(tuple) = value else {
        return None;
    };
    let set = Composite::set(tuple.items()).ok()?;
    (tuple.is_tuple() && set.items().eq(tuple.items())).then_some(Value::Composite(set))
}

/// Whether a bind took: `false` for a value the term's type does not
/// read, any other failure an error.
fn read(bound: Result<(), EvaluationError>) -> Result<bool, EvaluationError> {
    match bound {
        Ok(()) => Ok(true),
        Err(EvaluationError::KindMismatch { .. }) => Ok(false),
        Err(error) => Err(error),
    }
}

/// `value` read as a value of `kind`, the type of the variable an
/// equality carries it into: a number only as the number it is, as a join of
/// a read of one number type with a read of another matches by exact value
/// (#1078). The float `3.0` is the integer `3`, the float `3.5` is no
/// integer and no `natural:8`, and a `natural:8` reads a peer's `300` as
/// nothing. `None` for a value `kind` does not read.
fn read_in(kind: &Kind, value: &Value) -> Option<Value> {
    let read = kind.view(value.clone())?;
    (!value.data_type().is_number() || read.same_number(value)).then_some(read)
}

/// `value`, which the variable `from` holds, as the equality carries it
/// into the unbound `into`: as it is, unless `into` is of a type that
/// holds another number type than `value`'s, a join of two number types
/// the rule meets by value (#1078); then the number `into`'s type holds
/// exactly (the float `3.0` into an integer is `3`), or none (the float
/// `3.5` is no integer), as `Equality::holds` compares the two when both
/// are bound. A number written out is carried as the number it is, or not
/// at all where `into`'s type does not hold it ([`Kind::holds_written`]):
/// `?x = 1.5` gives a natural `?x` no value, and not `1`.
///
/// The operand of a quotient ([`Primitive::FRACTIONAL`]) is no join but the
/// value read as a float, so a whole number is the float nearest it there,
/// `9007199254740993` too, which no float holds exactly.
fn propagated(from: &Term<Any>, into: &Term<Any>, value: Value) -> Option<Value> {
    match (from, into.kind()) {
        (_, Some(Kind::Primitive(Primitive::FRACTIONAL)))
            if matches!(value, Value::UnsignedInt(_) | Value::SignedInt(_)) =>
        {
            value.viewed_as(ValueType::Float)
        }
        (Term::Variable { .. }, Some(kind)) if from.kind().is_some() => read_in(&kind, &value),
        (Term::Constant(_), Some(kind)) if value.data_type().is_number() => {
            kind.holds_written(&value)
        }
        _ => Some(value),
    }
}

impl Equality {
    /// This equality with each variable that declares no type, a side
    /// or a part of a map or a list, typed as `types` infers it: what the
    /// rule proved of the variable, a head's declared type among it,
    /// holds where the equality binds the variable too. So a member of a
    /// record bound by an optional field is of a kind that may be absent,
    /// and the record is built without it where it is.
    ///
    /// The shapes of a variable are left out. They say what a read of it
    /// elects among, while the equality itself decides what is equal to the
    /// map or the list: one it builds, as for a head, is of the values it is
    /// built from, whatever type a member is read through.
    pub(crate) fn typed(self, types: &TypeEnv) -> Self {
        let equal = |pattern| Self::typed_as(pattern, types, Kind::without_shapes);
        Self {
            this: equal(self.this),
            is: equal(self.is),
            meets: self.meets,
            waits: self.waits,
            holds: self.holds,
        }
    }

    /// `pattern`, a side of an equality, with each variable that declares no
    /// type of all that `types` infers of it, its shapes among it: what a
    /// variable equal to `pattern` is read by.
    pub(crate) fn typed_side(pattern: Pattern, types: &TypeEnv) -> Pattern {
        Self::typed_as(pattern, types, Kind::clone)
    }

    /// `pattern` with each variable that declares no type of what `said`
    /// makes of the one `types` infers.
    fn typed_as(pattern: Pattern, types: &TypeEnv, said: impl Fn(&Kind) -> Kind) -> Pattern {
        let leaf = |term: &Term<Any>| match term.name().and_then(|name| types.get(name)) {
            Some(kind) if term.kind().is_none() => {
                let name = term.name().unwrap_or_default();
                // Reads that round in different ways meet by value, so the
                // equality carries the number as it is.
                let kind = match types.reads_apart(name) {
                    true => kind.reading_every_number(),
                    false => said(kind),
                };
                Term::typed_var(name.to_string(), kind)
            }
            _ => term.clone(),
        };
        // A side that is one term is typed as it is; a map or a list is
        // rebuilt only where it holds a term to type.
        match pattern {
            Pattern::Term(term) => Pattern::Term(leaf(&term)),
            composite
                if composite.terms().into_iter().any(|term| {
                    term.kind().is_none()
                        && term.name().is_some_and(|name| types.get(name).is_some())
                }) =>
            {
                composite.map_terms(&leaf)
            }
            composite => composite,
        }
    }

    /// Whether two values are equal as this constraint decides it of a
    /// row both of whose sides are bound: one value, or two numbers of
    /// one value whatever types they were read as, the zeros one number
    /// (see [`Value::same_number`]), as a pattern and a pinned scan
    /// decide it.
    pub fn holds(this: &Value, is: &Value) -> bool {
        // `same_number` of two values that are not both numbers is `==`,
        // asked already.
        this == is
            || (this.data_type().is_number() && is.data_type().is_number() && this.same_number(is))
    }

    /// Whether `this_val` and `is_val`, the values of the terms `this` and
    /// `is`, are one value as this constraint decides it. Two numbers are
    /// compared as each was read ([`Self::holds`]), as a join of the two
    /// reads meets them: `4.3` read as `any` is not the natural `4` (#1081),
    /// and `!=`, the absence of this, keeps exactly the rows the join leaves
    /// out. Two other values of variables of declared types are compared
    /// through the meet of their types ([`Kind::intersect`]): one the meet
    /// does not read is no value of the joined variable, so it equals
    /// nothing.
    fn read_as_one(this: &Term<Any>, is: &Term<Any>, this_val: &Value, is_val: &Value) -> bool {
        if this_val.data_type().is_number() && is_val.data_type().is_number() {
            return Self::holds(this_val, is_val);
        }
        let meet = match (this, is) {
            (Term::Variable { .. }, Term::Variable { .. }) => this
                .kind()
                .zip(is.kind())
                .and_then(|(this, is)| this.intersect(&is)),
            _ => None,
        };
        match meet {
            Some(meet) => match (meet.view(this_val.clone()), meet.view(is_val.clone())) {
                (Some(this_val), Some(is_val)) => Self::holds(&this_val, &is_val),
                _ => false,
            },
            None => Self::holds(this_val, is_val),
        }
    }

    /// Creates a new equality constraint between two parameters.
    pub fn new(this: Term<Any>, is: Term<Any>) -> Self {
        Self {
            this: Pattern::Term(this),
            is: Pattern::Term(is),
            meets: Vec::new(),
            waits: Vec::new(),
            holds: Vec::new(),
        }
    }

    /// Creates an equality constraint between two patterns: a term, or a
    /// map or a list of terms.
    pub fn between(this: impl Into<Pattern>, is: impl Into<Pattern>) -> Self {
        Self {
            this: this.into(),
            is: is.into(),
            meets: Vec::new(),
            waits: Vec::new(),
            holds: Vec::new(),
        }
    }

    /// This equality, which finds in a tuple it takes apart what each variable
    /// of `read` stands for after `...`, where other premises read that
    /// variable: the items there as a tuple, and as a set where they are the
    /// members of one in its order.
    ///
    /// `[9 ... ?rest]` builds one tuple from the tuple `["a" "b"]` and from the
    /// set `#{"a" "b"}`, so `?list = [9 ... ?rest]` holds of both. Which of
    /// them `?rest` is, the premise that reads it says, whether it runs before
    /// or after this. Where no other reads it, it is the tuple. A variable it
    /// meets already it goes on to: a body planned a few premises at a time is
    /// told of the others before.
    pub(crate) fn meeting(mut self, read: &HashSet<String>) -> Self {
        let met = |name: &String| read.contains(name) || self.meets.contains(name);
        let runs = self.tuple_runs().into_iter().map(str::to_string);
        self.meets = runs.filter(met).collect();
        self
    }

    /// This equality with each set that takes members after `...` into
    /// variables of `known`, those other premises read, the set of what its
    /// parts are. `None` where it holds no such set.
    ///
    /// `#{9 ... ?list}` builds one set from the tuple `["a" "b"]`, from
    /// `["b" "a" "b"]` and from the set `#{"a" "b"}`, and `#{"a" "b"}` says
    /// nothing of which. So where another premise reads `?list`, this waits
    /// for it and makes the set, and is equal to the same values whatever else
    /// is read.
    pub(crate) fn making(&self, known: &HashSet<String>) -> Option<Self> {
        let mut waits = Vec::new();
        let made = Self {
            this: self.this.of_known_parts(known, &mut waits),
            is: self.is.of_known_parts(known, &mut waits),
            meets: self.meets.clone(),
            waits: Vec::new(),
            holds: self.holds.clone(),
        };
        waits.sort_unstable();
        waits.dedup();
        (!waits.is_empty()).then_some(Self { waits, ..made })
    }

    /// This equality, which waits for every one of `names`, those of a set it
    /// makes.
    pub(crate) fn awaiting(mut self, names: &HashSet<String>) -> Self {
        self.waits = names.iter().cloned().collect();
        self.waits.sort_unstable();
        self
    }

    /// The constants written beside `run` in the one set of this equality that
    /// takes members into it ([`Pattern::beside_run`]).
    pub(crate) fn beside_run(&self, run: &str) -> Option<Vec<Value>> {
        let holds = |side: &Pattern| {
            let mut runs = Vec::new();
            side.set_runs(&mut runs);
            runs.contains(&run)
        };
        match (holds(&self.this), holds(&self.is)) {
            (true, false) => self.this.beside_run(run),
            (false, true) => self.is.beside_run(run),
            _ => None,
        }
    }

    /// This equality, which where it gives `run` gives it with and without
    /// each of `constants`, those it takes out of the set: `?a` is
    /// `#{9 ... ?rest}` of a `?rest` that holds the `9` too. Where `run` has a
    /// value already, the set is the one its parts are of that.
    pub(crate) fn holding(&mut self, run: &str, constants: Vec<Value>) {
        if !self.holds.iter().any(|(held, _)| held == run) {
            self.holds.push((run.to_string(), constants));
        }
    }

    /// This equality as it takes sets that share `run` after their `...` apart,
    /// each into a variable of its own ([`Pattern::leaving`]), and as it then
    /// holds of the one `run`, which it waits for.
    pub(crate) fn sharing(
        &self,
        run: &str,
        named: &mut impl FnMut(&Term<Any>) -> Term<Any>,
    ) -> Option<[Self; 2]> {
        let leaving = Self {
            this: self.this.leaving(run, named),
            is: self.is.leaving(run, named),
            ..self.clone()
        };
        let made = self.making(&HashSet::from([run.to_string()]))?;
        let made = Self {
            this: made.this.without_gathered_sets(),
            is: made.is.without_gathered_sets(),
            ..made
        };
        Some([leaving, made])
    }

    /// Whether a side of this equality that holds a set which takes members
    /// into `run` is taken apart where `env` is bound: its other side is known,
    /// and not by `run`.
    pub(crate) fn gives(&self, run: &str, env: &Environment) -> bool {
        let takes = |side: &Pattern| {
            let mut runs = Vec::new();
            side.set_runs(&mut runs);
            runs.contains(&run)
        };
        let known = |side: &Pattern| !side.variables().contains(&run) && side.is_bound(env);
        (takes(&self.this) && known(&self.is)) || (takes(&self.is) && known(&self.this))
    }

    /// What this equality says of its sides beside the sets that take members
    /// after `...`, as an equality of its own. `None` where it says nothing
    /// more, or holds no such set.
    ///
    /// Beside [`making`](Self::making) it gives the variables that stand
    /// outside the sets without waiting for those inside.
    pub(crate) fn beside_sets(&self) -> Option<Self> {
        if !self.this.gathers_sets() && !self.is.gathers_sets() {
            return None;
        }
        let beside = Self {
            this: self.this.without_gathered_sets(),
            is: self.is.without_gathered_sets(),
            ..self.clone()
        };
        let says = |side: &Pattern, other: &Pattern| {
            side.is_composite() && !side.variables().is_empty() && !other.has_blank()
        };
        (says(&beside.this, &beside.is) || says(&beside.is, &beside.this)).then_some(beside)
    }

    /// The variables that stand after `...` in a tuple of either side.
    pub(crate) fn tuple_runs(&self) -> Vec<&str> {
        let mut runs = Vec::new();
        self.this.tuple_runs(&mut runs);
        self.is.tuple_runs(&mut runs);
        runs
    }

    /// `row`, which `self` extended `base` to, with the others it holds of:
    /// each where a variable it [meets](Self::meeting) is the set of the items
    /// that `row` holds as a tuple, and each where one it [holds](Self::holding)
    /// has the constants beside it too.
    fn met(&self, base: &Match, row: Match) -> Vec<Match> {
        let mut rows = vec![row];
        for name in &self.meets {
            if base.get(name).is_some() {
                continue;
            }
            let set = (rows[0].value_of(name)).and_then(as_set);
            if let Some(set) = set {
                let others = rows.clone().into_iter().map(|mut row| {
                    row.rebind(name, set.clone());
                    row
                });
                rows.extend(others.collect::<Vec<_>>());
            }
        }
        for (name, constants) in &self.holds {
            if base.get(name).is_some() {
                continue;
            }
            for constant in constants {
                let held = rows.iter().filter_map(|row| {
                    let Some(Value::Composite(set)) = row.value_of(name) else {
                        return None;
                    };
                    let items = set.items().chain([constant.clone()]);
                    let mut other = row.clone();
                    other.rebind(name, Value::from(Composite::set(items).ok()?));
                    Some(other)
                });
                let held: Vec<Match> = held.collect();
                rows.extend(held);
            }
        }
        rows
    }

    /// Returns the schema for this constraint.
    ///
    /// The schema describes what parameters the constraint requires to be evaluable.
    pub fn schema(&self) -> Schema {
        let mut schema = Schema::new();
        let requirement = Requirement::new_group();
        schema.insert(
            "this".into(),
            Field {
                description: "Term that must be equal to the \"is\" term.".into(),
                content_type: kind_of(&self.this),
                requirement: requirement.required(),
                cardinality: Cardinality::One,
            },
        );
        schema.insert(
            "is".into(),
            Field {
                description: "Term that must be equal to the \"this\" term.".into(),
                content_type: kind_of(&self.is),
                requirement: requirement.required(),
                cardinality: Cardinality::One,
            },
        );
        for at in 0..self.waits.len() {
            schema.insert(
                waited(at),
                Field {
                    description: "Variable of a set that is made of it.".into(),
                    content_type: None,
                    requirement: Requirement::Required(None),
                    cardinality: Cardinality::One,
                },
            );
        }
        schema
    }

    /// Estimates the cost of evaluating this constraint given the current environment.
    ///
    /// Returns `Some(cost)` if the constraint can be evaluated (at least one term is bound).
    /// Returns `None` if the constraint cannot be evaluated yet (neither term is bound).
    pub fn estimate(&self, env: &Environment) -> Option<usize> {
        // A side that is only ever built, the set of what its parts
        // are, is no way to bind its variables from the other side.
        // With the sets it makes of known variables it takes the rest apart.
        let ready = |side: &Pattern| match self.waits.as_slice() {
            [] => side.is_bound(env) || !side.builds_only(),
            waits => waits.iter().all(|name| env.contains(name)),
        };
        if (self.this.is_bound(env) | self.is.is_bound(env)) && ready(&self.this) && ready(&self.is)
        {
            Some(EQUALITY_COST)
        } else {
            None
        }
    }

    /// Returns the parameters for this constraint.
    pub fn parameters(&self) -> Parameters {
        let mut params = Parameters::new();
        for (name, side) in [("this", &self.this), ("is", &self.is)] {
            match side {
                Pattern::Term(term) => params.insert(name.to_string(), term.clone()),
                shape => params.set(name.to_string(), shape.clone()),
            }
        }
        for (at, name) in self.waits.iter().enumerate() {
            params.insert(waited(at), Term::var(name.clone()));
        }
        params
    }

    /// Evaluates the constraint against the current selection of matches.
    ///
    /// This method processes each match in the input selection and:
    /// - **Filters** matches where both terms are bound but have different values
    /// - **Infers** missing bindings when one term is bound and the other isn't
    /// - **Errors** when neither term is bound (ConstraintViolation)
    ///
    /// # Returns
    /// A stream of matches that satisfy the constraint, with any necessary
    /// variable bindings added through inference.
    pub fn evaluate<M: Selection>(self, selection: M) -> impl Selection {
        self.evaluate_telling(selection, |_, _| {})
    }

    /// [`evaluate`](Self::evaluate), telling `outgrown` of each row left
    /// out because a side is no value for the limit it would be past.
    pub(crate) fn evaluate_telling<M: Selection>(
        self,
        selection: M,
        outgrown: impl Fn(ValueLimit, &Match) + ConditionalSend,
    ) -> impl Selection {
        try_stream! {
            // The sides with the sets of the variables that are known built,
            // kept from one row to the next.
            let mut made: Option<(HashSet<String>, Self)> = None;
            for await candidate in selection {
                let base = candidate?;
                let known = self.holds.iter().map(|(name, _)| name);
                let known = known.filter(|name| base.get(name).is_some());
                let known: HashSet<String> = known.cloned().collect();
                if !known.is_empty() && made.as_ref().is_none_or(|(of, _)| *of != known) {
                    made = self.making(&known).map(|equality| (known.clone(), equality));
                }
                let of_known = made.as_ref().filter(|_| !known.is_empty());
                let sides = of_known.map_or(&self, |(_, equality)| equality);
                match (&sides.this, &sides.is) {
                    (Pattern::Term(this), Pattern::Term(is)) => {
                        match (base.lookup(this), base.lookup(is)) {
                            // Both Present: yield iff values match, two
                            // numbers of one value whatever types they
                            // were read as (see [`Value::same_number`]).
                            (Ok(Binding::Present(this_val)), Ok(Binding::Present(is_val))) => {
                                if Self::read_as_one(this, is, &this_val, &is_val) {
                                    yield base;
                                }
                            }
                            // Both Absent: Nothing == Nothing, yield.
                            (Ok(Binding::Absent), Ok(Binding::Absent)) => {
                                yield base;
                            }
                            // One side Absent, other Present: disjoint kinds
                            // (Nothing vs primitive), can never be equal: filter.
                            (Ok(Binding::Absent), Ok(Binding::Present(_)))
                            | (Ok(Binding::Present(_)), Ok(Binding::Absent)) => {}
                            // One side Present, other unbound: propagate the value.
                            // A value the unbound term's type does not
                            // read makes no row, as a scan into the same
                            // term passes it over, and a variable's
                            // number of another number type is carried
                            // only as the number it is ([`propagated`]).
                            (Err(_), Ok(Binding::Present(is_val))) => {
                                let mut extension = base.clone();
                                if let Some(is_val) = propagated(is, this, is_val)
                                    && read(extension.bind(this, is_val))?
                                {
                                    yield extension;
                                }
                            }
                            (Ok(Binding::Present(this_val)), Err(_)) => {
                                let mut extension = base.clone();
                                if let Some(this_val) = propagated(this, is, this_val)
                                    && read(extension.bind(is, this_val))?
                                {
                                    yield extension;
                                }
                            }
                            // One side Absent, other unbound: propagate Absent
                            // iff the unbound term's kind explicitly admits
                            // Nothing. Types are checked, not assumed:
                            // carrying a claimed absence into a term requires
                            // the term to have opted into absence, so an
                            // untyped term filters.
                            (Ok(Binding::Absent), Err(_)) => {
                                if is.is_optional() {
                                    let mut extension = base.clone();
                                    extension.bind_absent(is)?;
                                    yield extension;
                                }
                            }
                            (Err(_), Ok(Binding::Absent)) => {
                                if this.is_optional() {
                                    let mut extension = base.clone();
                                    extension.bind_absent(this)?;
                                    yield extension;
                                }
                            }
                            // Neither bound: equality has nothing to work with.
                            (Err(_), Err(_)) => {
                                Err(EvaluationError::ConstraintViolation {
                                    constraint: format!("{} == {}", this, is)
                                })?;
                            }
                        }
                    }
                    (this, is) => {
                        if self.meets.is_empty() && self.holds.is_empty() {
                            if let Some(extension) = Self::unify(base, this, is, &outgrown)? {
                                yield extension;
                            }
                        } else if let Some(extension) =
                            Self::unify(base.clone(), this, is, &outgrown)?
                        {
                            for row in self.met(&base, extension) {
                                yield row;
                            }
                        }
                    }
                }
            }
        }
    }

    /// One row of an equality a side of which is a map
    /// or a list of terms. A side every variable of which has a value is
    /// that value: with both, the row passes when they are one value;
    /// with one, the other side takes it apart, binding its variables,
    /// and a value it does not match filters the row. A side that is
    /// bound to nothing has no value of any shape, so the row is
    /// filtered, also where the other side holds a blank and is no value. With neither, the equality has nothing to work with.
    ///
    /// A side past a limit is no value either. Where the other side is one,
    /// the two are not equal, and nothing is left out. Where neither is,
    /// the row would have held the value: `outgrown` is told.
    fn unify(
        base: Match,
        this: &Pattern,
        is: &Pattern,
        outgrown: impl Fn(ValueLimit, &Match),
    ) -> Result<Option<Match>, EvaluationError> {
        // A term absent in the row filters it, unless the term is of a
        // kind that may be absent: as a member of a map, the record is
        // built without it (see [`Pattern::build`]).
        let absent = |side: &Pattern| {
            side.terms()
                .into_iter()
                .any(|term| !term.is_optional() && matches!(base.lookup(term), Ok(Binding::Absent)))
        };
        if absent(this) || absent(is) {
            return Ok(None);
        }
        let (value, other) = match (this.make(&base)?, is.make(&base)?) {
            // Two numbers of one value are equal whatever types they
            // were read as (see [`Value::same_number`]); a pair of one
            // type compares as it did.
            (Made::Value(this_val), Made::Value(is_val)) => {
                return Ok(Self::holds(&this_val, &is_val).then_some(base));
            }
            (Made::Value(value), _) => (value, is),
            (_, Made::Value(value)) => (value, this),
            (Made::Outgrown(limit), _) | (_, Made::Outgrown(limit)) => {
                outgrown(limit, &base);
                return Ok(None);
            }
            (Made::Nothing, Made::Nothing) => {
                // A side whose variables are all decided, each a value or
                // missing, and which still is no value (a rest that is not
                // a map, a missing value and no member of a map) equals
                // nothing.
                let decided = |side: &Pattern| {
                    let mut terms = side.terms().into_iter();
                    !side.has_blank() && terms.all(|term| base.lookup(term).is_ok())
                };
                if decided(this) || decided(is) {
                    return Ok(None);
                }
                return Err(EvaluationError::ConstraintViolation {
                    constraint: format!("{} == {}", this, is),
                });
            }
        };
        let mut extension = base.clone();
        Ok(other.unify(&value, &mut extension)?.then_some(extension))
    }
}

impl Display for Equality {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match (&self.this, &self.is) {
            (Pattern::Term(this), Pattern::Term(is)) => write!(f, "{} == {}", this, is),
            (this, is) => write!(f, "{} == {}", this, is),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pattern::ListPattern;
    use futures_util::TryStreamExt;

    /// A tuple taken apart gives what its `...` took as a tuple, and where
    /// another premise reads that variable also as the set of it, if the items
    /// are the members of one in its order.
    #[dialog_common::test]
    async fn it_meets_a_set_with_what_a_tuple_took() -> Result<(), EvaluationError> {
        let text = |items: &[&str]| -> Vec<Value> {
            items.iter().map(|it| Value::String((*it).into())).collect()
        };
        let tuple = |items: Vec<Value>| Value::from(Composite::tuple(items).expect("a tuple"));
        let set = |items: Vec<Value>| Value::from(Composite::set(items).expect("a set"));
        let run = ListPattern::tuple([]).with_run(Term::var("rest"));
        let equality = Equality::between(Term::<Any>::var("all"), Pattern::List(run));
        let read = HashSet::from(["rest".to_string()]);
        for (items, sorted) in [
            (vec!["a", "b"], true),
            (vec![], true),
            (vec!["b", "a"], false),
            (vec!["a", "a"], false),
        ] {
            let taken = tuple(text(&items));
            let mut expected = vec![taken.clone()];
            let mut row = Match::new();
            row.bind(&Term::var("all"), taken.clone())?;
            for met in [false, true] {
                let equality = match met {
                    true => equality.clone().meeting(&read),
                    false => equality.clone(),
                };
                if met && sorted {
                    expected.push(set(text(&items)));
                }
                let rows: Vec<Match> = equality.evaluate(row.clone().seed()).try_collect().await?;
                let rests: Vec<Value> = (rows.iter())
                    .filter_map(|row| row.value_of("rest").cloned())
                    .collect();
                assert_eq!(rests, expected, "{items:?}");
            }
        }
        Ok(())
    }

    /// The operand of a quotient reads any whole number, as the float nearest
    /// it (#2154), where a variable that is a float is joined with the exact
    /// number only.
    #[dialog_common::test]
    async fn it_reads_a_whole_number_as_the_nearest_float_for_a_quotient()
    -> Result<(), EvaluationError> {
        let beyond = Value::UnsignedInt(9_007_199_254_740_993);
        let nearest = Value::Float(9_007_199_254_740_992.0);
        let natural = Term::typed_var("n", Kind::from(ValueType::UnsignedInt));
        for (kind, carried) in [
            (Kind::from(Primitive::FRACTIONAL), vec![nearest]),
            (Kind::from(ValueType::Float), vec![]),
        ] {
            let read = Term::typed_var("read", kind);
            let mut candidate = Match::new();
            candidate.bind(&Term::var("n"), beyond.clone())?;
            let rows: Vec<Match> = Equality::new(read.clone(), natural.clone())
                .evaluate(candidate.seed())
                .try_collect()
                .await?;
            let found = rows
                .iter()
                .map(|row| row.lookup(&read).and_then(|binding| binding.content()))
                .collect::<Result<Vec<_>, _>>()?;
            assert_eq!(found, carried);
        }
        Ok(())
    }

    /// Two integer variables, one bound to a float a read of another
    /// number type gave it (#1078): the float is carried into the
    /// unbound side only where it is that integer exactly.
    #[dialog_common::test]
    async fn it_equates_a_float_with_an_integer_variable_by_exact_value()
    -> Result<(), EvaluationError> {
        let integer = Kind::from(ValueType::SignedInt);
        let x = Term::typed_var("x", integer.clone());
        let y = Term::typed_var("y", integer);
        for (float, carried) in [
            (3.0, Some(Value::SignedInt(3))),
            (-0.0, Some(Value::SignedInt(0))),
            (3.5, None),
        ] {
            let mut candidate = Match::new();
            candidate.bind(&Term::var("x"), Value::Float(float))?;
            let results: Vec<Match> = Equality::new(x.clone(), y.clone())
                .evaluate(candidate.seed())
                .try_collect()
                .await?;
            let found = results
                .iter()
                .map(|row| row.lookup(&y).and_then(|binding| binding.content()))
                .collect::<Result<Vec<_>, _>>()?;
            assert_eq!(
                found,
                carried.into_iter().collect::<Vec<_>>(),
                "{float} into y"
            );
        }
        Ok(())
    }

    /// A side decided to be missing, alone or as an item of a list,
    /// equals no composite, though its type admits absence and the other
    /// side holds a blank and so is no value either. A side nothing
    /// decided is still an error.
    #[dialog_common::test]
    async fn it_equates_a_missing_value_with_no_composite() -> Result<(), EvaluationError> {
        let missing = Term::<Any>::typed_var("x", Kind::from(Primitive::ALL).optional());
        let open =
            Pattern::map([(Value::String("m".into()), Term::<Any>::blank())]).expect("a map");
        let mut row = Match::new();
        row.bind_absent(&missing)?;
        for side in [
            Pattern::from(missing.clone()),
            Pattern::list([missing.clone()]),
            Pattern::tuple([Term::Constant(Value::from(1u32)), missing.clone()]),
            Pattern::map([(Value::String("n".into()), Pattern::tuple([missing.clone()]))])
                .expect("a map"),
        ] {
            for equality in [
                Equality::between(side.clone(), open.clone()),
                Equality::between(open.clone(), side.clone()),
            ] {
                let evaluated = equality.clone().evaluate(row.clone().seed());
                let rows: Vec<Match> = evaluated.try_collect().await?;
                assert!(rows.is_empty(), "{equality}: {rows:?}");

                let undecided = equality.evaluate(Match::new().seed());
                let error = undecided.try_collect::<Vec<Match>>().await.err();
                assert!(
                    matches!(error, Some(EvaluationError::ConstraintViolation { .. })),
                    "{side:?}: {error:?}"
                );
            }
        }
        Ok(())
    }

    #[dialog_common::test]
    async fn it_passes_when_both_terms_equal() -> Result<(), EvaluationError> {
        let constraint = Equality::new(Term::var("x"), Term::var("y"));

        let mut candidate = Match::new();
        candidate.bind(&Term::var("x"), Value::from(42))?;
        candidate.bind(&Term::var("y"), Value::from(42))?;

        let results: Vec<Match> = constraint.evaluate(candidate.seed()).try_collect().await?;

        assert_eq!(results.len(), 1, "Should have one result");
        assert_eq!(
            results[0].lookup(&Term::var("x"))?.content()?,
            Value::from(42),
            "x should still be 42"
        );

        Ok(())
    }

    #[dialog_common::test]
    async fn it_filters_when_terms_differ() -> Result<(), EvaluationError> {
        let constraint = Equality::new(Term::var("x"), Term::var("y"));

        let mut candidate = Match::new();
        candidate.bind(&Term::var("x"), Value::from(42))?;
        candidate.bind(&Term::var("y"), Value::from(99))?;

        let results: Vec<Match> = constraint.evaluate(candidate.seed()).try_collect().await?;

        assert_eq!(
            results.len(),
            0,
            "Should have no results when values don't match"
        );

        Ok(())
    }

    #[dialog_common::test]
    async fn it_infers_this_from_is() -> Result<(), EvaluationError> {
        let constraint = Equality::new(Term::var("x"), Term::var("y"));

        let mut candidate = Match::new();
        candidate.bind(&Term::var("y"), Value::from(42))?;

        let results: Vec<Match> = constraint.evaluate(candidate.seed()).try_collect().await?;

        assert_eq!(results.len(), 1, "Should have one result");
        assert_eq!(
            results[0].lookup(&Term::var("x"))?.content()?,
            Value::from(42),
            "x should be inferred as 42"
        );

        Ok(())
    }

    #[dialog_common::test]
    fn it_estimates_zero_cost_when_bound() {
        let constraint = Equality::new(Term::var("x"), Term::var("y"));

        let mut env = Environment::new();
        env.add("x");

        assert_eq!(
            constraint.estimate(&env),
            Some(EQUALITY_COST),
            "Should return cost when at least one term is bound"
        );
    }

    #[dialog_common::test]
    fn it_estimates_none_when_unbound() {
        let constraint = Equality::new(Term::var("x"), Term::var("y"));
        let env = Environment::new();

        assert_eq!(
            constraint.estimate(&env),
            None,
            "Should return None when neither term is bound"
        );
    }

    /// Untyped term sides produce `None` content_type: no
    /// static info is available without rule-compile time
    /// unification.
    #[dialog_common::test]
    fn schema_unknown_term_yields_none() {
        let constraint = Equality::new(Term::var("x"), Term::var("y"));
        let schema = constraint.schema();
        let this_field = schema.get("this").expect("this field present");
        let is_field = schema.get("is").expect("is field present");
        assert!(this_field.content_type().is_none());
        assert!(is_field.content_type().is_none());
    }

    /// Absent on both sides: Nothing == Nothing, yield.
    #[dialog_common::test]
    async fn it_yields_when_both_sides_absent() -> Result<(), EvaluationError> {
        let constraint = Equality::new(Term::var("x"), Term::var("y"));

        let mut candidate = Match::new();
        candidate.bind_absent(&Term::<Any>::var("x"))?;
        candidate.bind_absent(&Term::<Any>::var("y"))?;

        let results: Vec<Match> = constraint.evaluate(candidate.seed()).try_collect().await?;

        assert_eq!(results.len(), 1, "Absent == Absent should yield");
        Ok(())
    }

    /// Absent on one side, Present on the other: disjoint kinds,
    /// filter.
    #[dialog_common::test]
    async fn it_filters_when_absent_meets_present() -> Result<(), EvaluationError> {
        let constraint = Equality::new(Term::var("x"), Term::var("y"));

        let mut candidate = Match::new();
        candidate.bind_absent(&Term::<Any>::var("x"))?;
        candidate.bind(&Term::var("y"), Value::from(42))?;

        let results: Vec<Match> = constraint.evaluate(candidate.seed()).try_collect().await?;

        assert_eq!(results.len(), 0, "Absent == Present should filter");
        Ok(())
    }

    /// Absent on one side, unbound on the other where the unbound
    /// term's kind admits Nothing: propagate Absent.
    #[dialog_common::test]
    async fn it_infers_absent_into_optional_term() -> Result<(), EvaluationError> {
        let constraint = Equality::new(
            Term::var("x"),
            Term::<Any>::from(Term::<Option<String>>::var("y")),
        );

        let mut candidate = Match::new();
        candidate.bind_absent(&Term::<Any>::var("x"))?;

        let results: Vec<Match> = constraint.evaluate(candidate.seed()).try_collect().await?;

        assert_eq!(results.len(), 1);
        assert_eq!(results[0].lookup(&Term::<Any>::var("y"))?, Binding::Absent);
        Ok(())
    }

    /// Absent on one side, unbound on the other where the unbound
    /// term's kind does NOT admit Nothing: filter (would propagate
    /// Absent into a non-optional slot).
    #[dialog_common::test]
    async fn it_filters_absent_into_required_term() -> Result<(), EvaluationError> {
        let constraint = Equality::new(Term::var("x"), Term::<Any>::from(Term::<String>::var("y")));

        let mut candidate = Match::new();
        candidate.bind_absent(&Term::<Any>::var("x"))?;

        let results: Vec<Match> = constraint.evaluate(candidate.seed()).try_collect().await?;

        assert_eq!(
            results.len(),
            0,
            "Absent cannot bind a non-optional term: filter"
        );
        Ok(())
    }

    /// An *untyped* term does not accept a propagated Absent either:
    /// carrying a claimed absence into a term requires the term to
    /// have explicitly opted into absence (an `Option`-typed kind).
    #[dialog_common::test]
    async fn it_filters_absent_into_untyped_term() -> Result<(), EvaluationError> {
        let constraint = Equality::new(Term::var("x"), Term::var("y"));

        let mut candidate = Match::new();
        candidate.bind_absent(&Term::<Any>::var("x"))?;

        let results: Vec<Match> = constraint.evaluate(candidate.seed()).try_collect().await?;

        assert_eq!(
            results.len(),
            0,
            "an untyped term has not opted into absence: filter"
        );
        Ok(())
    }

    /// A typed constant on one side produces a concrete primitive
    /// for that field's content_type.
    #[dialog_common::test]
    fn schema_lifts_typed_constant_to_primitive() {
        let constraint = Equality::new(Term::var("x"), Term::constant(42u32));
        let schema = constraint.schema();
        let is_field = schema.get("is").expect("is field present");
        let content = is_field.content_type().expect("content_type present");
        assert_eq!(content.as_value_type(), Some(ValueType::UnsignedInt));
    }

    /// `{label: ?label, tag: tag}`, a record whose `tag` member is `tag`.
    fn record(tag: Term<Any>) -> Pattern {
        Pattern::map([
            ("label".to_string(), Pattern::Term(Term::var("label"))),
            ("tag".to_string(), Pattern::Term(tag)),
        ])
        .expect("a pattern")
    }

    fn labelled(tag: Option<&str>) -> Result<Match, EvaluationError> {
        let mut candidate = Match::new();
        candidate.bind(&Term::var("label"), Value::String("M1".into()))?;
        match tag {
            Some(tag) => candidate.bind(&Term::var("tag"), Value::String(tag.into()))?,
            None => candidate.bind_absent(&Term::<Any>::var("tag"))?,
        }
        Ok(candidate)
    }

    /// A record built in a rule's body leaves out a member whose variable
    /// is absent and of a kind that may be: the row stands, its record
    /// without the member. Present, the member is in it.
    #[dialog_common::test]
    async fn it_builds_a_record_leaving_out_an_absent_optional_member()
    -> Result<(), EvaluationError> {
        let tag: Term<Any> = Term::<Option<String>>::var("tag").into();
        let constraint = Equality::between(record(tag), Term::<Any>::var("row"));
        for (given, built) in [
            (None, vec![("label", "M1")]),
            (Some("x"), vec![("label", "M1"), ("tag", "x")]),
        ] {
            let results: Vec<Match> = constraint
                .clone()
                .evaluate(labelled(given)?.seed())
                .try_collect()
                .await?;
            assert_eq!(results.len(), 1, "{given:?}");
            let expected = Composite::map(built.iter().map(|(key, value)| {
                (Value::String((*key).into()), Value::String((*value).into()))
            }))
            .expect("a map");
            assert_eq!(
                results[0].value_of("row"),
                Some(&Value::Composite(expected)),
                "{given:?}"
            );
        }
        Ok(())
    }

    /// A record whose absent member's variable is of a required kind, or
    /// of none, is not built: the row is filtered, as before.
    #[dialog_common::test]
    async fn it_filters_a_record_with_an_absent_required_member() -> Result<(), EvaluationError> {
        for tag in [
            Term::<Any>::from(Term::<String>::var("tag")),
            Term::<Any>::var("tag"),
        ] {
            let constraint = Equality::between(record(tag.clone()), Term::<Any>::var("row"));
            let results: Vec<Match> = constraint
                .evaluate(labelled(None)?.seed())
                .try_collect()
                .await?;
            assert_eq!(results.len(), 0, "{tag:?}");
        }
        Ok(())
    }

    /// A record a row holds without an optional member is taken apart
    /// with the member's variable absent.
    #[dialog_common::test]
    async fn it_takes_apart_a_record_without_an_optional_member() -> Result<(), EvaluationError> {
        let tag: Term<Any> = Term::<Option<String>>::var("tag").into();
        let constraint = Equality::between(record(tag), Term::<Any>::var("row"));
        let mut candidate = Match::new();
        candidate.bind(
            &Term::var("row"),
            Value::Composite(
                Composite::map([(Value::String("label".into()), Value::String("M1".into()))])
                    .expect("a map"),
            ),
        )?;
        let results: Vec<Match> = constraint.evaluate(candidate.seed()).try_collect().await?;
        assert_eq!(results.len(), 1);
        assert_eq!(
            results[0].lookup(&Term::<Any>::var("tag"))?,
            Binding::Absent
        );
        assert_eq!(
            results[0].value_of("label"),
            Some(&Value::String("M1".into()))
        );
        Ok(())
    }
}
