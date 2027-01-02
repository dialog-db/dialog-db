//! A [`Definition`] to the rule the engine plans and runs.
//!
//! [`Definition::lower`] gives each member of `:when` its premise and each
//! fact written its write, and compiles the rule of them. What the engine
//! needs and an author does not write is added here and is no part of the
//! form:
//!
//! - A quotient reads its operands as floats and stands beside the engine's
//!   own quotient of `1` by its divisor, which answers of every divisor but a
//!   whole zero.
//! - What arithmetic gives a variable is compared with it as a number, `=`,
//!   and not as the value it is stored as.
//! - `(text ?0)` where only a term can stand is that term and a premise of its
//!   type.
//! - An `unless` that reads by a key a premise binds, or takes a value apart,
//!   asks of a concept of that one relation, as it is of one premise.
//!
//! A definition is lowered where it is checked. One that lowers is a rule that
//! plans, and one that does not is refused here, with the reason.

use std::borrow::Cow;
#[cfg(feature = "count-rows")]
use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::mem;
use std::ptr;
use std::sync::Arc;

use thiserror::Error;

use super::collected::{Steps, gathered, gathers};
use super::error::shown;
use super::settle::terms_of;
use super::write::{spelled_premise, spelled_shape};
use super::{
    Comparison, Constraint, Deduce, Definition, Fact, Fold, Formula, Gathered, Induce, Items,
    Kind as Said, Layer, Member, NamedDefinition, Pick, Premise, Shape, Term, The, Write, Written,
    word,
};
use crate::attribute::{self, AttributeDescriptor, Keyed, The as Attribute};
use crate::concept::descriptor::{ConceptDescriptor, ConceptFieldDescriptor};
use crate::concept::query::ConceptQuery;
use crate::constraint::{self, Coalesce, Equality};
use crate::corpus::{Composite, Entity, Type as ValueType, Value};
use crate::error::TypeError;
use crate::formula::arguments::{Arguments, arguments};
use crate::formula::{name, query::FormulaQuery};
use crate::notation::fold::is_fold;
use crate::parameters::Parameters;
use crate::pattern::{
    ListPattern, MapPattern, MapPatternError, Pattern, SetPart, SetPattern, SetPatternError,
};
use crate::proposition::Proposition;
use crate::proposition::shaped::{Read, Selected, Shaped};
use crate::resolver::ResolverQuery;
use crate::rule::canonical::{Label, Trigger};
use crate::rule::write;
use crate::rule::{DeduceDescriptor, DeductiveRule, InduceDescriptor, InductiveRule, TypeEnv};
use crate::selective::{Ranking, Selective};
use crate::term::Term as EngineTerm;
use crate::type_system::{Primitive, Type as Kind};
use crate::types::Any;
use crate::{Aggregator, Cardinality, Schema};
use dialog_corpus::Relation;
use dialog_corpus::position::Position;
use dialog_corpus::{is_channel, is_layer, memory_layer};

pub(super) const QUOTIENT: &str = "math/quotient";

/// The formula that divides two whole numbers as whole ones, 9 by 2 is 4, and
/// any others as `dialog/math-quotient` does: the engine's own quotient, which
/// a rule built in Rust or stored before holds.
pub(super) const DIVIDE: &str = "dialog/math-divide";

/// The engine's name of what `formula` applies, which it says in full:
/// `math/sum` of `dialog/math-sum`.
fn engine_name(formula: &Formula) -> Option<&'static str> {
    if formula.name == DIVIDE {
        return Some(QUOTIENT);
    }
    name::engine(&formula.name)
}

/// The arithmetic whose result is compared with a variable as a number.
const ARITHMETIC: [&str; 8] = [
    "math/sum",
    "math/difference",
    "math/product",
    QUOTIENT,
    "math/modulo",
    "math/floor",
    "math/round",
    "math/truncate",
];

/// The formulas that give a whole number of any sign, whatever they are given.
const WHOLE: [&str; 3] = ["math/floor", "math/round", "math/truncate"];

/// The engine's name of a source and its fallback.
const COALESCE: &str = "coalesce";

/// The formula that names an entity by a record.
const ENTITY_FROM: &str = "entity/from";

/// The cell a formula gives its value in, where it gives one.
const OUTPUT: &str = "is";

/// The layer commands are written to, and the family of the named ones.
const CHANNEL: &str = "channel:";

/// The rule a [`Definition`] is to the engine.
#[derive(Clone, Debug)]
pub enum Lowered {
    /// Of a [`Definition::Deduce`].
    Deduce(Box<DeductiveRule>),
    /// Of a [`Definition::Induce`].
    Induce(Box<InductiveRule>),
}

/// A place in a definition, as an error names it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Place {
    /// `:of`, the entity of a fact.
    Entity,
    /// The layer of a fact.
    Layer,
    /// The key of an entry.
    Key,
    /// `:deduced`.
    Deduced,
    /// What stands after `...`.
    Rest,
    /// The value of a fact written.
    Written,
    /// The variable an aggregate folds, or the position it is in the order of.
    Folded,
    /// A side of a comparison that is not `=`.
    Compared,
    /// The text of a `starts-with`.
    Prefix,
    /// What a formula of numbers is given or gives.
    Number,
    /// A cell of `coalesce`.
    Coalesced,
    /// A cell of what reads the tree's own nodes.
    Cell,
    /// A read by a key a premise binds, or of a pattern, in an `unless`.
    Unless,
    /// One of several facts under one `unless`.
    Together,
    /// `(option …)`.
    Optional,
    /// `(type term)` as a premise.
    Typed,
    /// How a fact is written.
    Pick,
}

impl fmt::Display for Place {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Place::Entity => "the entity of a fact is a variable, `_` or an entity",
            Place::Layer => {
                "a deduction concludes in a memory or a session layer, or in one its premises \
                 bind, and an induction writes to a layer it names"
            }
            Place::Key => {
                "the key of an entry is a variable or a text, and of one by position a position"
            }
            Place::Deduced => "`:deduced` is `true`, `false`, a variable or `_`",
            Place::Rest => "what takes the rest is a variable or `_`, of no type",
            Place::Written => {
                "a fact written has a value its premises give: no `_`, but for a retraction of \
                 whatever its relation holds"
            }
            Place::Folded => "an aggregate folds a variable",
            Place::Compared => "only `=` compares a record, a tuple or a list",
            Place::Prefix => "`starts-with` takes a text or a variable after it",
            Place::Number => "a formula of numbers takes and gives terms",
            Place::Coalesced => "`coalesce` takes and gives terms",
            Place::Cell => "what reads a node takes and gives terms",
            Place::Unless => {
                "an `unless` that reads by key or takes a value apart asks for a value that is \
                 there, and `:deduced` only of a value by a written key"
            }
            Place::Together => {
                "several facts under one `unless` are of one entity, and each has a value that is \
                 there and says nothing of `:deduced`"
            }
            Place::Optional => {
                "a value that may be absent is a variable: the value of a fact, or a member of a \
                 record, a tuple or a list"
            }
            Place::Typed => "a premise of a type is of a variable",
            Place::Pick => "a fact is written `dialog/claim-one` or `dialog/claim-many`",
        })
    }
}

/// What a definition says in a rule about syntax alone.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum OfSyntax {
    /// `:names`, what the names its templates write mean.
    Names,
    /// `(count ?0)` or `(distinct ?0)` in a fact that is read.
    Gathered,
    /// `(keyword ?0)`, the kind of a node.
    Node,
    /// `(... ?0 b ... ?1)`, `...` more than once among the parts of one list.
    Spread,
    /// `{?0 ?1}`, an entry of any key.
    Entry,
}

impl fmt::Display for OfSyntax {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            OfSyntax::Names => "`:names`, what the names of a template mean",
            OfSyntax::Gathered => {
                "every value read at once, `(count ?0)` or `(distinct ?0)` in a fact that is read"
            }
            OfSyntax::Node => "the kind of a node, as in `(keyword ?part)`",
            OfSyntax::Spread => {
                "`...` more than once, as in `(app/do ... (assert ?fact) ... (retract ?other))`"
            }
            OfSyntax::Entry => "an entry of any key, as in `{?key ?value}`",
        })
    }
}

/// Why a definition is no rule the engine runs.
#[derive(Clone, Debug, PartialEq, Error)]
pub enum LowerError {
    /// A rule with no premise that must hold is never run.
    #[error("a rule reads at least one fact, and this one has no premise that must hold")]
    NoPremise,
    /// A rule that writes nothing.
    #[error("a rule writes at least one fact")]
    NoWrite,
    /// A variable of an `(unless …)` that no premise binds.
    #[error("?{0} is in an `unless` and no premise binds it: `_` is anything at all")]
    UnboundInUnless(String),
    /// A variable of a fact written that no premise binds.
    #[error("?{0} is written and no premise binds it")]
    UnboundInWrite(String),
    /// Something the engine cannot take where it stands.
    #[error("{found} stands where it cannot: {place}")]
    Misplaced {
        /// The place, which says what it takes.
        place: Place,
        /// What stands there.
        found: String,
    },
    /// `(text ?0)` in an `(unless …)`, where only a term can stand: that no
    /// such value exists and that the value is of the type are two premises,
    /// and an `unless` negates one.
    #[error("{0} in an `unless` is a premise of its own, and an `unless` is of one")]
    TypedInUnless(String),
    /// A variable equal to a number its type does not have.
    #[error("?{name} is said to be of {kind}, which has no {number}")]
    NotOfType {
        /// The variable.
        name: String,
        /// The type said of it, or of one equal to it.
        kind: String,
        /// The number.
        number: String,
    },
    /// A number said to be of a type that does not have it, `(natural 4.3)`.
    #[error("{0} is no number: its type does not have it")]
    NotHeld(String),
    /// A listing of no case.
    #[error("a listing names at least one case")]
    NoCase,
    /// A type of the records that hold no member.
    #[error("a record a term is of names at least one member")]
    NoMember,
    /// A quotient in an `(unless …)` whose divisor is not known and whose
    /// result could be an infinity.
    #[error(
        "a quotient in an `unless` by a divisor that a premise binds is asked only of a result \
         that is written out: bind the quotient outside, and compare it in the `unless`"
    )]
    QuotientInUnless,
    /// A quotient of a variable that is read as a number of any type.
    #[error(
        "?{0} is divided, or divides, and is read as no one type of number, such as `(float ?{0})`: \
         a quotient would make a float of it wherever it stands"
    )]
    OpenQuotient(String),
    /// A command taken back.
    #[error("a command holds for one commit and nothing keeps it, so it is not retracted")]
    RetractsCommand,
    /// An aggregate in a rule that writes.
    #[error("an induction writes one fact for each match, and folds none: a deduction folds")]
    FoldInInduction,
    /// No formula has the name.
    #[error("there is no formula `{0}`")]
    UnknownFormula(String),
    /// A formula is given or gives what it has no cell for.
    #[error("`{formula}` has no `:{cell}`: it has {cells}")]
    UnknownCell {
        /// The formula.
        formula: String,
        /// The key.
        cell: String,
        /// The cells it has.
        cells: String,
    },
    /// A formula is given other arguments than it takes.
    #[error("`{formula}` takes {takes}, and is given {found}")]
    Arguments {
        /// The formula.
        formula: String,
        /// How its arguments are written.
        takes: String,
        /// What it is given.
        found: String,
    },
    /// A formula lacks a cell it needs.
    #[error("`{formula}` is given no `:{cell}`")]
    MissingCell {
        /// The formula.
        formula: String,
        /// The cell.
        cell: String,
    },
    /// What a rule about syntax alone says, which a compile runs and no query
    /// does: how a form is taken apart, and what the names it writes mean.
    #[error(
        "{found} has {what}, which only a rule about syntax says: a compile runs it, and no query does"
    )]
    OfSyntax {
        /// Which of them.
        what: OfSyntax,
        /// The premise, or the shape, that says it.
        found: String,
    },
    /// A gather among what must not hold.
    #[error(
        "{0} gathers in an `unless`: gather it outside, and say in the `unless` what the result \
         must not be"
    )]
    GatherInUnless(String),
    /// A rule that writes gathers for itself and reads no command. It fires on
    /// what its own premises read, and a fact that is gathered is none of
    /// them: what it wrote would stand though the gather comes to another
    /// value.
    #[error(
        "a rule that writes and gathers by a `({0} …)` of its own would not write again when what \
         is gathered changes: conclude it by another rule, `(rule (deduce (?shop :shop/left \
         ({0} ?item))) (?shop :shop/name _) (?item :item/shop ?shop))`, and read that here, \
         under a guard, `(?shop :shop/left ?left) (unless (?shop :shop/noted ?left))`. One that \
         reads a command gathers when the command comes"
    )]
    GatherFiresNothing(&'static str),
    /// A step of a rule that gathers has no name.
    #[error("what a rule gathers cannot be worked out by a rule of its own: {0}")]
    Step(String),
    /// The name of a relation the engine does not take.
    #[error("{relation} names no relation: {reason}")]
    Relation {
        /// The name.
        relation: String,
        /// Why.
        reason: String,
    },
    /// A set whose parts do not say which of them a member is in.
    #[error("{0}")]
    Set(#[from] SetPatternError),
    /// A record that is none.
    #[error("{0}")]
    Record(#[from] MapPatternError),
    /// A rule whose variables cannot be told apart, so it has no name.
    #[error("the rule has no canonical form: {0}")]
    Unnamed(String),
    /// The rule the premises and writes make is refused.
    #[error("{0}")]
    Rule(#[from] TypeError),
}

/// What an error says stands somewhere, as the grammar writes it.
struct Found(String);

impl From<&Value> for Found {
    fn from(value: &Value) -> Self {
        Found(shown(value))
    }
}

impl From<&Shape> for Found {
    fn from(shape: &Shape) -> Self {
        Found(spelled_shape(shape))
    }
}

impl From<&Term> for Found {
    fn from(term: &Term) -> Self {
        Found::from(&Shape::Term(term.clone()))
    }
}

impl From<&Layer> for Found {
    fn from(layer: &Layer) -> Self {
        match layer {
            Layer::Named(layer) => Found::from(&Value::Entity(layer.clone())),
            Layer::Unsaid => Found(word::BLANK.into()),
            Layer::Variable(name) => Found(named(name)),
        }
    }
}

impl From<Pick> for Found {
    fn from(pick: Pick) -> Self {
        Found(word::pick_name(pick).into())
    }
}

fn misplaced<T>(place: Place, found: impl Into<Found>) -> Result<T, LowerError> {
    let Found(found) = found.into();
    Err(LowerError::Misplaced { place, found })
}

#[cfg(feature = "count-rows")]
thread_local! {
    /// The definitions lowered on this thread.
    static LOWERED: Cell<usize> = const { Cell::new(0) };
}

/// The definitions lowered on this thread, so far: what a test bounds by how
/// often a stored rule is read. Behind the `count-rows` feature.
#[cfg(feature = "count-rows")]
pub fn definitions_lowered() -> usize {
    LOWERED.with(Cell::get)
}

impl Definition {
    /// The rule this is to the engine, planned, or why it is none. It has the
    /// name of this definition.
    pub fn lower(&self) -> Result<Lowered, LowerError> {
        // Lowered first: why a definition is no rule says more than why it has
        // no name.
        let lowered = self.lowered()?;
        let named = (self.named()).map_err(|error| LowerError::Unnamed(error.to_string()))?;
        Ok(lowered.defined_as(named))
    }

    fn lowered(&self) -> Result<Lowered, LowerError> {
        #[cfg(feature = "count-rows")]
        LOWERED.with(|lowered| lowered.set(lowered.get() + 1));
        match self {
            Definition::Deduce(rule) => rule.lower().map(|rule| Lowered::Deduce(Box::new(rule))),
            Definition::Induce(rule) => rule.lower().map(|rule| Lowered::Induce(Box::new(rule))),
        }
    }
}

impl NamedDefinition {
    /// The rule this is to the engine, planned, under its own name, or why it
    /// is none.
    pub fn lower(&self) -> Result<Lowered, LowerError> {
        Ok(self.definition().lowered()?.defined_as(self.clone()))
    }
}

impl Lowered {
    fn defined_as(self, named: NamedDefinition) -> Self {
        let named = Arc::new(named);
        match self {
            Lowered::Deduce(rule) => Lowered::Deduce(Box::new(rule.defined_as(named))),
            Lowered::Induce(rule) => Lowered::Induce(Box::new(rule.defined_as(named))),
        }
    }
}

impl Deduce {
    fn lower(&self) -> Result<DeductiveRule, LowerError> {
        if !self.names.is_empty() {
            return of_syntax_alone(OfSyntax::Names, "the rule".into());
        }
        no_syntax(&self.when, &[&self.assert])?;
        let mut rule = self.clone();
        let mut steps = Steps::of(&self.when, &[&self.assert]);
        if gathers(&self.when) {
            rule.when = steps.read(&self.when)?;
        }
        let steps = lowered(steps)?;
        viewed(&mut rule.when, &mut [&mut rule.assert])?;
        Ok(rule.lower_viewed()?.in_steps(steps))
    }

    fn lower_viewed(&self) -> Result<DeductiveRule, LowerError> {
        let mut body = Body::of(&self.when)?;
        let assert = self
            .assert
            .iter()
            .map(|write| body.write(write, Verb::Conclude))
            .collect::<Result<Vec<_>, _>>()?;
        if assert.is_empty() {
            return Err(LowerError::NoWrite);
        }
        let needs = needs(&self.when);
        let rule = DeduceDescriptor {
            deduce: write::Deduce {
                when: body.when,
                unless: body.unless,
                assert,
                needs,
            },
        }
        .compile_defined()?;
        // A layer that the premises bind to what is no entity.
        if let Some(name) = rule.misplaced().and_then(EngineTerm::name) {
            return misplaced(Place::Layer, Found(name.to_string()));
        }
        Ok(rule)
    }
}

impl Induce {
    fn lower(&self) -> Result<InductiveRule, LowerError> {
        no_syntax(&self.when, &[&self.assert, &self.retract])?;
        if let Some(into) = gathered(&self.when)
            && !commanded(&self.when)
        {
            return Err(LowerError::GatherFiresNothing(word::gather_word(into)));
        }
        let mut rule = self.clone();
        let mut steps = Steps::of(&self.when, &[&self.assert, &self.retract]);
        if gathers(&self.when) {
            rule.when = steps.read(&self.when)?;
        }
        let steps = lowered(steps)?;
        viewed(&mut rule.when, &mut [&mut rule.assert, &mut rule.retract])?;
        Ok(rule.lower_viewed()?.in_steps(steps))
    }

    fn lower_viewed(&self) -> Result<InductiveRule, LowerError> {
        let mut body = Body::gathered(&self.when, &self.on)?;
        let mut writes = |writes: &[Write], verb| {
            writes
                .iter()
                .map(|write| body.write(write, verb))
                .collect::<Result<Vec<_>, _>>()
        };
        let assert = writes(&self.assert, Verb::Assert)?;
        let retract = writes(&self.retract, Verb::Retract)?;
        if assert.is_empty() && retract.is_empty() {
            return Err(LowerError::NoWrite);
        }
        let needs = needs(&self.when);
        Ok(InduceDescriptor {
            induce: write::Induce {
                when: body.when,
                unless: body.unless,
                assert,
                retract,
                needs,
                label: Label {
                    trigger: Trigger::new(self.on.iter().map(ToString::to_string)),
                },
            },
        }
        .compile_defined()?)
    }
}

/// Whether one of `when` reads a command that has to be there.
fn commanded(when: &[Member]) -> bool {
    when.iter().any(|member| {
        matches!(member, Member::Holds(Premise::Fact(Fact { layer: Layer::Named(layer), is, .. }))
            if is_channel(layer) && !matches!(is, Shape::Optional(_)))
    })
}

/// Each of `steps` as the engine runs it.
fn lowered(steps: Steps) -> Result<Vec<DeductiveRule>, LowerError> {
    let steps = steps
        .steps
        .into_iter()
        .map(|step| match step.named.lower()? {
            Lowered::Deduce(rule) => Ok(*rule),
            Lowered::Induce(_) => Err(LowerError::NoWrite),
        });
    steps.collect()
}

/// Says each number with a type, `(integer 4)`, as a variable of the type and,
/// among what must hold, what it equals: `(integer ?n)` and `(?n = 4)`, which
/// is what an author can write of the same rule. It is the number the type has
/// for it, so `(float 9007199254740993)` is `9007199254740992`.
///
/// Two places take the number itself. A write has a type of its own. And what
/// an `unless` compares or computes is no read, so that the type only says
/// which number it is.
fn viewed(when: &mut Vec<Member>, writes: &mut [&mut Vec<Write>]) -> Result<(), LowerError> {
    let mut taken = BTreeSet::new();
    for member in when.iter() {
        let premises = member.premises().iter();
        premises.for_each(|premise| premise.name(&mut taken));
    }
    let all = writes.iter().flat_map(|writes| writes.iter());
    all.for_each(|write| write.name(&mut taken));
    name_blanks(when, &mut taken);

    let mut made = Vec::new();
    let mut refused = None;
    let mut view = |term: &mut Term, alone: bool| {
        let Term::Number { kind, value } = &*term else {
            return;
        };
        let Some(number) = kind.is_number().then(|| kind.held(value)).flatten() else {
            refused
                .get_or_insert_with(|| LowerError::NotHeld(format!("({kind} {})", shown(value))));
            return;
        };
        if alone {
            *term = Term::Constant(number);
            return;
        }
        let mut at = made.len() + 1;
        while taken.contains(&format!("[{at}]")) {
            at += 1;
        }
        let name = format!("[{at}]");
        taken.insert(name.clone());
        made.push(Member::Holds(Premise::Constraint(Constraint {
            left: Shape::Term(Term::Variable {
                name: name.clone(),
                kind: None,
            }),
            is: Comparison::Equal,
            right: Shape::Term(Term::Constant(number)),
        })));
        *term = Term::Variable {
            name,
            kind: Some(Said::Type(*kind)),
        };
    };
    for member in when.iter_mut() {
        let negated = matches!(member, Member::Unless(_));
        for premise in member.premises_mut() {
            match premise {
                Premise::Fact(fact) => {
                    terms_of(&mut fact.is, false, &mut |term, _| view(term, false))
                }
                Premise::Constraint(constraint) => {
                    present(&mut constraint.left, negated, &mut view);
                    present(&mut constraint.right, negated, &mut view);
                }
                Premise::Formula(formula) => {
                    present(&mut formula.input, negated, &mut view);
                    present(&mut formula.output, negated, &mut view);
                }
                Premise::Typed(_)
                | Premise::Gathered(_)
                | Premise::Collected(_)
                | Premise::Node { .. } => {}
            }
        }
    }
    for write in writes.iter_mut().flat_map(|writes| writes.iter_mut()) {
        match &mut write.is {
            Written::Each(Shape::Term(_)) | Written::Fold(_) => {}
            Written::Each(Shape::Optional(held)) if matches!(**held, Shape::Term(_)) => {}
            Written::Each(is) => terms_of(is, false, &mut |term, _| view(term, false)),
        }
    }
    if let Some(refused) = refused {
        return Err(refused);
    }
    name_constants(when, &mut taken, &mut made);
    when.append(&mut made);
    Ok(())
}

/// `each` of the terms of `shape`, with `alone`, but for what may be absent:
/// that is of a type, which a number alone does not say.
fn present(shape: &mut Shape, alone: bool, each: &mut dyn FnMut(&mut Term, bool)) {
    match shape {
        Shape::Term(term) => each(term, alone),
        Shape::Optional(held) => terms_of(held, false, &mut |term, _| each(term, false)),
        Shape::Record { entries, .. } => {
            for (_, held) in entries {
                present(held, alone, each);
            }
        }
        Shape::Tuple(items) | Shape::List(items) => {
            for held in &mut items.first {
                present(held, alone, each);
            }
        }
        Shape::Set(_) | Shape::Spread(_) => {}
    }
}

/// Names each constant among `members` that stands in a cell the engine takes
/// a variable of its value in and not the value itself, the source of a
/// `coalesce` and the whole number a formula of [`WHOLE`] gives, and says in
/// `made` what it equals. So `(4.0 = ?0)` beside `({:value ?0 :default 4.0}
/// coalesce ?1)` is lowered with the number in the place of `?0` as it is
/// without. The fallback of a `coalesce` that must hold is named where it and
/// the result are numbers the engine holds as two types: it takes no such two,
/// and a definition holds `4.0` as `4`, so one its author wrote as two floats
/// can be of two types here.
fn name_constants(members: &mut [Member], taken: &mut BTreeSet<String>, made: &mut Vec<Member>) {
    let mut at = 0;
    let mut name = |shape: &mut Shape| {
        let name = loop {
            at += 1;
            let name = format!("[{at}]");
            if taken.insert(name.clone()) {
                break name;
            }
        };
        let variable = Shape::Term(Term::Variable { name, kind: None });
        let constant = mem::replace(shape, variable.clone());
        made.push(Member::Holds(Premise::Constraint(Constraint {
            left: variable,
            is: Comparison::Equal,
            right: constant,
        })));
    };
    for member in members {
        let must_hold = matches!(member, Member::Holds(_));
        let [Premise::Formula(formula)] = member.premises_mut() else {
            continue;
        };
        match engine_name(formula) {
            Some(COALESCE) => {
                let Shape::Record { entries, .. } = &mut formula.input else {
                    continue;
                };
                for (key, held) in entries {
                    let named = match key {
                        Value::String(key) if key == "value" => {
                            matches!(held, Shape::Term(Term::Constant(_)))
                        }
                        Value::String(key) if key == "default" => {
                            must_hold && numbers_of_two_types(held, &formula.output)
                        }
                        _ => false,
                    };
                    if named {
                        name(held);
                    }
                }
            }
            Some(whole) if WHOLE.contains(&whole) => {
                if let cell @ Shape::Term(Term::Constant(_)) = &mut formula.output {
                    name(cell);
                }
            }
            _ => {}
        }
    }
}

/// Whether both are numbers, each a constant, that the engine holds as two
/// types.
fn numbers_of_two_types(one: &Shape, other: &Shape) -> bool {
    let number = |shape: &Shape| match shape {
        Shape::Term(Term::Constant(
            value @ (Value::UnsignedInt(_)
            | Value::SignedInt(_)
            | Value::Float(_)
            | Value::Decimal(_)),
        )) => Some(held(value).data_type()),
        _ => None,
    };
    matches!((number(one), number(other)), (Some(one), Some(other)) if one != other)
}

/// Names each blank among `members` that an `=` has for a side, so that it is
/// lowered, or refused, as a variable named nowhere else is.
fn name_blanks(members: &mut [Member], taken: &mut BTreeSet<String>) {
    let mut at = 0;
    let mut name = |shape: &mut Shape| {
        let Shape::Term(Term::Blank { kind }) = shape else {
            return;
        };
        let kind = kind.take();
        let name = loop {
            at += 1;
            let name = format!("[{at}]");
            if taken.insert(name.clone()) {
                break name;
            }
        };
        *shape = Shape::Term(Term::Variable { name, kind });
    };
    for member in members {
        if let Member::Holds(Premise::Constraint(Constraint {
            left,
            is: Comparison::Equal,
            right,
        })) = member
        {
            name(left);
            name(right);
        }
    }
}

/// Refuses what a rule about syntax alone says, wherever it stands: a reading
/// of every value at once, the kind of a node, and a shape of a form's parts.
fn no_syntax(members: &[Member], writes: &[&Vec<Write>]) -> Result<(), LowerError> {
    // A gather says premises of its own.
    for premise in members.iter().flat_map(Member::premises) {
        if let Premise::Collected(held) = premise {
            no_syntax(&held.when, &[])?;
        }
    }
    let mut found = BTreeSet::new();
    let mut see = |shape: &Shape| {
        found.extend(of_syntax(shape).map(|what| (what, spelled_shape(shape))));
    };
    let mut premises = BTreeSet::new();
    for premise in members.iter().flat_map(Member::premises) {
        match premise {
            Premise::Fact(fact) => see(&fact.is),
            Premise::Constraint(constraint) => {
                see(&constraint.left);
                see(&constraint.right);
            }
            Premise::Formula(formula) => {
                see(&formula.input);
                see(&formula.output);
            }
            Premise::Typed(_) => {}
            Premise::Collected(held) => see(&held.of),
            Premise::Gathered(_) => {
                premises.insert((OfSyntax::Gathered, spelled_premise(premise)));
            }
            Premise::Node { .. } => {
                premises.insert((OfSyntax::Node, spelled_premise(premise)));
            }
        }
    }
    for write in writes.iter().flat_map(|writes| writes.iter()) {
        if let Written::Each(is) = &write.is {
            see(is);
        }
    }
    // The least of them, so that no order of the premises shows.
    match premises.into_iter().chain(found).next() {
        Some((what, found)) => of_syntax_alone(what, found),
        None => Ok(()),
    }
}

fn of_syntax_alone<T>(what: OfSyntax, found: String) -> Result<T, LowerError> {
    Err(LowerError::OfSyntax { what, found })
}

/// What `shape` says that only a rule about syntax does.
fn of_syntax(shape: &Shape) -> Option<OfSyntax> {
    match shape {
        Shape::Term(_) => None,
        Shape::Record {
            entries,
            each,
            rest,
        } => {
            let each = each.as_ref().map(|_| OfSyntax::Entry);
            let held = entries.iter().filter_map(|(_, held)| of_syntax(held));
            let rest = rest.as_deref().and_then(of_syntax);
            held.chain(each).chain(rest).min()
        }
        Shape::Tuple(items) | Shape::List(items) => {
            let spreads = items.first.iter();
            let spreads = spreads.filter(|held| matches!(held, Shape::Spread(_)));
            let several = spreads.count() + usize::from(items.rest.is_some()) > 1;
            let held = items.first.iter().filter_map(of_syntax);
            held.chain(several.then_some(OfSyntax::Spread)).min()
        }
        Shape::Set(parts) => parts.iter().filter_map(of_syntax).min(),
        Shape::Spread(held) | Shape::Optional(held) => of_syntax(held),
    }
}

/// The relations `members` read that a rule of the notation's own derives, a
/// fold's: the rule answers nothing while none does.
fn needs(members: &[Member]) -> Vec<String> {
    let mut needs = Vec::new();
    for premise in members.iter().flat_map(Member::premises) {
        if let Premise::Fact(Fact {
            the: The::Relation(relation),
            ..
        }) = premise
            && is_fold(relation.as_str())
            && !needs.iter().any(|need| need == relation.as_str())
        {
            needs.push(relation.to_string());
        }
    }
    needs
}

/// What a rule does with a fact it writes.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Verb {
    Conclude,
    Assert,
    Retract,
}

/// The body of a rule as it is put together.
struct Body {
    when: Vec<Proposition>,
    unless: Vec<Proposition>,
    /// The names of the variables what must hold names.
    bound: BTreeSet<String>,
    /// The names of all the definition's variables, which none made here has.
    taken: BTreeSet<String>,
    made: usize,
    /// What stands beside the quotients.
    quotients: Vec<Proposition>,
    /// The names of the variables a quotient takes.
    divided: BTreeSet<String>,
    /// The names of the variables that are numbers wherever they stand: what a
    /// formula of numbers gives, and what a fact is read as a number under.
    numbers: BTreeSet<String>,
    /// The names of the variables that only pass a result on (see [`passed`]).
    passed: BTreeSet<String>,
    /// The names of the variables that stand once among the premises: a result
    /// of such a name is compared with nothing.
    once: BTreeSet<String>,
    /// Whether what is being lowered must not hold.
    negated: bool,
}

impl Body {
    /// Of a deduction: a premise for each fact, as whether a cycle of rules
    /// settles is judged by the relation each premise reads.
    fn of(members: &[Member]) -> Result<Self, LowerError> {
        Self::made(members, BTreeMap::new())
    }

    /// Of an effect, which is on no cycle and fires on facts of the relations
    /// `on`, or on all it reads where there are none: one premise for those of
    /// an entity, so that the facts of a command, which come together, fire it
    /// in one evaluation. A fact it does not fire on stands apart, as what
    /// moved a relation that rules derive is told where it is read by itself.
    fn gathered(members: &[Member], on: &[Relation]) -> Result<Self, LowerError> {
        Self::made(members, beside(members, on))
    }

    /// The body of `members`, with the facts of each entity of `beside` read
    /// where the first of them stands.
    fn made(members: &[Member], beside: BTreeMap<&str, Vec<&Fact>>) -> Result<Self, LowerError> {
        let mut bound = BTreeSet::new();
        let mut absent = BTreeSet::new();
        // Those that only the facts of one `unless` name, each of several.
        let mut inner = BTreeSet::new();
        for member in members {
            match member {
                Member::Holds(premise) => premise.name(&mut bound),
                Member::Unless(premises) => {
                    let several = shared(premises);
                    let mut names = BTreeSet::new();
                    premises.iter().for_each(|premise| premise.name(&mut names));
                    absent.extend(names.difference(&several).cloned());
                    inner.extend(several);
                }
            }
        }
        if let Some(name) = absent.difference(&bound).next() {
            return Err(LowerError::UnboundInUnless(name.clone()));
        }
        if !members
            .iter()
            .any(|member| matches!(member, Member::Holds(_)))
        {
            return Err(LowerError::NoPremise);
        }
        let taken = &bound | &inner;
        let mut body = Body {
            when: Vec::new(),
            unless: Vec::new(),
            taken,
            bound,
            made: 0,
            quotients: Vec::new(),
            divided: BTreeSet::new(),
            numbers: BTreeSet::new(),
            passed: passed(members),
            once: once(members),
            negated: false,
        };
        for member in members {
            match member {
                Member::Holds(premise) => {
                    let facts = match premise {
                        Premise::Fact(fact) => about(fact).and_then(|of| beside.get(of)),
                        _ => None,
                    };
                    let at = facts.and_then(|facts| {
                        let is_it = |fact: &&Fact| matches!(premise, Premise::Fact(it) if ptr::eq(it, *fact));
                        facts.iter().position(is_it)
                    });
                    let lowered = match (at, facts) {
                        (Some(0), Some(facts)) => body.whole(facts)?,
                        // Read with the first.
                        (Some(_), _) => continue,
                        _ => body.premise(premise)?,
                    };
                    body.when.push(lowered);
                }
                Member::Unless(premises) => {
                    body.negated = true;
                    let lowered = match premises.as_slice() {
                        [premise] => body.premise(premise)?,
                        several => body.together(several)?,
                    };
                    body.negated = false;
                    body.unless.push(lowered);
                }
            }
        }
        fits(members)?;
        body.ties(members);
        body.divides()?;
        body.when.append(&mut body.quotients);
        Ok(body)
    }

    /// What an equality among `members` ties to a result that a variable only
    /// passes on is a number as the result is: it is the same rule as one in
    /// which the formula gives it that variable.
    fn ties(&mut self, members: &[Member]) {
        for member in members {
            if let Member::Holds(Premise::Constraint(Constraint {
                left: Shape::Term(Term::Variable { name: left, .. }),
                is: Comparison::Equal,
                right: Shape::Term(Term::Variable { name: right, .. }),
            })) = member
            {
                for (result, tied) in [(left, right), (right, left)] {
                    if self.passed.contains(result) && self.numbers.contains(result) {
                        self.numbers.insert(tied.clone());
                    }
                }
            }
        }
    }

    /// Whether each variable a quotient takes is a number of one type. One read
    /// as a value of any type would be narrowed to a float by the quotient, for
    /// the rest of the rule as well, and a whole zero among them would divide.
    /// So it is asked of what the rest of the rule reads it as.
    fn divides(&self) -> Result<(), LowerError> {
        if self.divided.is_subset(&self.numbers) {
            return Ok(());
        }
        let premises = write::premises(self.when.clone(), self.unless.clone());
        // What does not type is refused with its reason when it is compiled.
        let Ok(types) = TypeEnv::infer(&premises) else {
            return Ok(());
        };
        let open = |name: &&String| {
            let name = named(name);
            // One equal to a number written out is that number.
            types.tied(&name).is_none()
                && types.get(&name).is_none_or(|kind| {
                    kind.sized_view().is_none()
                        && kind.primitive_part().required().as_singleton().is_none()
                })
        };
        match self.divided.difference(&self.numbers).find(open) {
            Some(name) => Err(LowerError::OpenQuotient(name.clone())),
            None => Ok(()),
        }
    }

    /// The name of a variable the definition does not have.
    fn fresh(&mut self) -> String {
        loop {
            self.made += 1;
            let name = format!("[{}]", self.made);
            if !self.taken.contains(&name) {
                return named(&name);
            }
        }
    }

    fn premise(&mut self, premise: &Premise) -> Result<Proposition, LowerError> {
        match premise {
            Premise::Fact(fact) => self.fact(fact),
            Premise::Formula(formula) => self.formula(formula),
            Premise::Constraint(constraint) => self.constraint(constraint),
            Premise::Typed(Term::Variable {
                name,
                kind: Some(kind),
            }) => Ok(typed(EngineTerm::var(named(name)), kind_of(kind)?)),
            Premise::Typed(term) => misplaced(Place::Typed, term),
            Premise::Gathered(_) => of_syntax_alone(OfSyntax::Gathered, spelled_premise(premise)),
            // Read from its step before this.
            Premise::Collected(_) => Err(LowerError::GatherInUnless(spelled_premise(premise))),
            Premise::Node { .. } => of_syntax_alone(OfSyntax::Node, spelled_premise(premise)),
        }
    }

    /// The premise that all of `facts` hold of one entity: a concept with a
    /// field for each.
    fn together(&mut self, facts: &[Premise]) -> Result<Proposition, LowerError> {
        let mut of = None;
        let mut fields = Vec::with_capacity(facts.len());
        for premise in facts {
            let Premise::Fact(fact) = premise else {
                return misplaced(Place::Together, Found(spelled_premise(premise)));
            };
            if *of.get_or_insert(&fact.of) != &fact.of {
                return misplaced(Place::Together, &fact.of);
            }
            if fact.deduced.is_some() || matches!(fact.is, Shape::Optional(_)) {
                return misplaced(Place::Together, Found(spelled_premise(premise)));
            }
            fields.push(self.field(fact)?);
        }
        let of = match of {
            // Its facts alone name it, so it is any entity.
            Some(Term::Variable { name, .. }) if !self.bound.contains(name) => EngineTerm::blank(),
            Some(of) => entity(of)?,
            None => return Err(LowerError::NoPremise),
        };
        concept_of(of, fields)
    }

    /// The premise that reads `facts`, all of one entity, as one concept.
    fn whole(&mut self, facts: &[&Fact]) -> Result<Proposition, LowerError> {
        for fact in facts {
            self.counts(fact);
        }
        let fields = facts.iter().map(|fact| self.field(fact));
        let fields = fields.collect::<Result<_, _>>()?;
        concept_of(entity(&facts[0].of)?, fields)
    }

    /// What a fact reads, and the key it reads an entry by.
    fn read_of(&mut self, the: &The) -> Result<(Attribute, Option<EngineTerm<Any>>), LowerError> {
        Ok(match the {
            The::Relation(relation) => (Attribute::Relation(related(relation)?), None),
            The::Entry {
                domain,
                name,
                position,
            } => {
                let the = Attribute::collection(domain.clone(), keyed(*position));
                // An entry of any key is one entry a row, so its key is a
                // variable, one that nothing else reads.
                let key = match name {
                    Term::Blank { kind: None } if self.negated => EngineTerm::blank(),
                    Term::Blank { kind: None } => EngineTerm::var(self.fresh()),
                    name => entry_key(name, *position)?,
                };
                (the, Some(key))
            }
        })
    }

    /// `fact` as a field of a concept.
    fn field<'a>(&mut self, fact: &'a Fact) -> Result<Field<'a>, LowerError> {
        let (the, key) = self.read_of(&fact.the)?;
        let (cardinality, pick) = picked(fact.pick);
        Ok(Field {
            the,
            cardinality,
            pick,
            among: &fact.among,
            layer: read_in(&fact.layer),
            is: &fact.is,
            key,
        })
    }

    /// Keep which variables `fact` reads as a number.
    fn counts(&mut self, fact: &Fact) {
        if !self.negated {
            fact.is.terms(&mut |term| {
                if let Term::Variable {
                    name,
                    kind: Some(Said::Type(word)),
                } = term
                    && Primitive::NUMBERS.includes(Kind::from(word.value_type()).primitive_part())
                {
                    self.numbers.insert(name.clone());
                }
            });
        }
    }

    /// The premise that reads `fact`: of the concept of its one relation, whose
    /// rows a rule and the facts written give alike, and which a cycle of rules
    /// and an effect ask by what changed. What such a concept does not say, that
    /// the fact may be absent or whether a rule gave it, is asked of the
    /// relation itself. So is which of its values comes first in an order: a
    /// concept that ranks a field is a relation of its own, and a rule reading
    /// it inside the cycle of the one it ranks was not known to ask what no row
    /// of a cycle keeps.
    ///
    /// An entry's concept is of its whole collection. To deny one entry through
    /// it would deny them all where the rule concludes another, and it ranks no
    /// entry's values, so both are asked of the entry.
    fn fact(&mut self, fact: &Fact) -> Result<Proposition, LowerError> {
        self.counts(fact);
        let ranked = picked(fact.pick).1.is_some();
        let whole = match fact.the {
            The::Relation(_) => !ranked,
            The::Entry { .. } => !self.negated && !ranked,
        };
        if whole && fact.deduced.is_none() && !matches!(fact.is, Shape::Optional(_)) {
            return concept_of(entity(&fact.of)?, vec![self.field(fact)?]);
        }
        let (the, key) = self.read_of(&fact.the)?;
        let the = match the {
            Attribute::Relation(relation) => Selected::Relation(relation.into()),
            collection => Selected::Collection(collection),
        };
        let (optional, is) = match &fact.is {
            Shape::Optional(inner) => match &**inner {
                Shape::Term(_) => (true, &**inner),
                other => return misplaced(Place::Optional, other),
            },
            is => (false, is),
        };
        let (cardinality, pick) = picked(fact.pick);
        let layer = read_in(&fact.layer);
        let deduced = match &fact.deduced {
            None | Some(Term::Blank { kind: None }) => EngineTerm::blank(),
            Some(Term::Blank { kind: Some(kind) }) if is_type(kind, ValueType::Boolean) => {
                EngineTerm::blank()
            }
            Some(Term::Constant(Value::Boolean(deduced))) => EngineTerm::from(*deduced),
            Some(Term::Variable { name, kind })
                if kind
                    .as_ref()
                    .is_none_or(|kind| is_type(kind, ValueType::Boolean)) =>
            {
                EngineTerm::var(named(name))
            }
            Some(other) => return misplaced(Place::Deduced, other),
        };
        if self.negated && key.is_some() && optional {
            return misplaced(Place::Unless, &fact.is);
        }
        // The engine runs a read of a term as one premise, also by a key that
        // is a text or any. By a key that a premise binds, or of a pattern, it
        // is more than one, and an `unless` is of one.
        let by_variable = key.as_ref().is_some_and(|key| key.name().is_some());
        if self.negated && (by_variable || !matches!(is, Shape::Term(_))) {
            if fact.deduced.is_some() || optional {
                return misplaced(Place::Unless, &fact.is);
            }
            return concept_of(entity(&fact.of)?, vec![self.field(fact)?]);
        }
        Ok(Shaped::read(Read {
            the,
            cardinality,
            pick: pick.map(|pick| Ranking::new(pick, fact.among.clone())),
            optional,
            of: entity(&fact.of)?,
            is: pattern(is, Sets::Parted)?,
            key,
            cause: EngineTerm::blank(),
            layer,
            deduced,
        })?)
    }

    fn constraint(&mut self, constraint: &Constraint) -> Result<Proposition, LowerError> {
        let Constraint { left, is, right } = constraint;
        for (side, other) in [(left, right), (right, left)] {
            // A record of values is a value, and a blank equals it wherever it
            // is one.
            let equals = *is == Comparison::Equal
                && matches!(side, Shape::Term(Term::Blank { kind: None }))
                && !matches!(other, Shape::Term(_) | Shape::Optional(_));
            if matches!(side, Shape::Term(Term::Blank { .. })) && !equals {
                return misplaced(Place::Compared, side);
            }
        }
        if *is == Comparison::Equal {
            let this = self.side(left)?;
            let is = self.side(right)?;
            return Ok(constraint::Constraint::Equality(Equality::between(this, is)).into());
        }
        let of = self.operand(left, Place::Compared)?;
        let with = self.operand(right, Place::Compared)?;
        use constraint::{AtLeast, AtMost, GreaterThan, LessThan, StartsWith};
        Ok(match is {
            Comparison::Equal | Comparison::Less => {
                constraint::Constraint::LessThan(LessThan::new(of, with))
            }
            Comparison::LessOrEqual => constraint::Constraint::AtMost(AtMost::new(of, with)),
            Comparison::Greater => constraint::Constraint::GreaterThan(GreaterThan::new(of, with)),
            Comparison::GreaterOrEqual => constraint::Constraint::AtLeast(AtLeast::new(of, with)),
            Comparison::StartsWith => match with.narrow::<String>() {
                Ok(prefix) if !prefix.is_blank() => {
                    constraint::Constraint::StartsWith(StartsWith::new(of, prefix))
                }
                _ => return misplaced(Place::Prefix, right),
            },
        }
        .into())
    }

    fn formula(&mut self, formula: &Formula) -> Result<Proposition, LowerError> {
        let said = || formula.name.clone();
        let Some(name) = engine_name(formula) else {
            return Err(LowerError::UnknownFormula(said()));
        };
        let named = in_cells(formula)?;
        let formula = named.as_ref().unwrap_or(formula);
        if name == COALESCE {
            return self.coalesce(formula);
        }
        let resolver = resolver(name);
        let schema = schema_of(name).ok_or_else(|| LowerError::UnknownFormula(said()))?;
        let known = || schema.iter().map(|(cell, _)| cell.as_str());
        let inputs = required(&schema);
        let gives = |cell: &str| schema.contains(cell);
        let mut cells: Vec<(String, &Shape)> = Vec::new();
        // One input stands bare or under its cell. What `entity/from` is given
        // is a record itself.
        let named = |input: &Shape, one: &str| match input {
            Shape::Record {
                entries,
                each: None,
                rest: None,
            } => {
                name != ENTITY_FROM
                    && matches!(entries.as_slice(), [(Value::String(cell), _)] if cell == one)
            }
            _ => false,
        };
        match (&formula.input, inputs.as_slice()) {
            (input, [one]) if !named(input, one) => cells.push((one.to_string(), input)),
            (
                Shape::Record {
                    entries,
                    each: None,
                    rest: None,
                },
                _,
            ) => {
                for (key, held) in entries {
                    cells.push((cell(key)?, held));
                }
            }
            (input, several) => {
                return Err(LowerError::MissingCell {
                    formula: said(),
                    cell: match input {
                        Shape::Term(_) => several.iter().find(|cell| **cell != "of"),
                        _ => several.first(),
                    }
                    .copied()
                    .unwrap_or_default()
                    .into(),
                });
            }
        }
        // A formula that gives several values gives them by their cells.
        match &formula.output {
            output if gives(OUTPUT) => cells.push((OUTPUT.into(), output)),
            Shape::Record {
                entries,
                each: None,
                rest: None,
            } => {
                for (key, held) in entries {
                    cells.push((cell(key)?, held));
                }
            }
            _ => {
                return Err(LowerError::MissingCell {
                    formula: said(),
                    cell: OUTPUT.into(),
                });
            }
        }
        if let Some((cell, _)) = cells.iter().find(|(cell, _)| !gives(cell)) {
            return Err(LowerError::UnknownCell {
                formula: said(),
                cell: cell.clone(),
                cells: known().collect::<Vec<_>>().join(", "),
            });
        }
        if let Some(missing) = inputs
            .iter()
            .find(|input| !cells.iter().any(|(cell, _)| cell == *input))
        {
            return Err(LowerError::MissingCell {
                formula: said(),
                cell: missing.to_string(),
            });
        }
        if ARITHMETIC.contains(&name) {
            let floats = name == QUOTIENT && formula.name != DIVIDE;
            return self.arithmetic(name, floats, cells);
        }
        let mut parameters = Parameters::new();
        for (cell, held) in cells {
            match &resolver {
                Some(_) => parameters.insert(cell, self.operand(held, Place::Cell)?),
                None => {
                    let mut given = self.side(held)?;
                    // A whole number no whole type of the engine holds is the
                    // float it is, and stands apart where the formula takes or
                    // gives whole numbers alone: it is no number of theirs.
                    let kind = schema.get(&cell).and_then(|field| field.content_type());
                    let floats = |kind: &Kind| kind.primitive_part().contains(ValueType::Float);
                    if let Pattern::Term(constant @ EngineTerm::Constant(Value::Float(_))) = &given
                        && matches!(held, Shape::Term(Term::Constant(number)) if whole(number))
                        && kind.is_some_and(|kind| !floats(kind))
                    {
                        let apart = EngineTerm::<Any>::var(self.fresh());
                        self.holds(Equality::new(apart.clone(), constant.clone()));
                        given = apart.into();
                    }
                    parameters.set(cell, given)
                }
            };
        }
        match resolver {
            Some(resolver) => Ok(resolver.with_parameters(&parameters).into()),
            None => apply(name, parameters),
        }
    }

    /// `cells` of the arithmetic `name`, each operand a term, read as a float
    /// where `floats` says so.
    fn arithmetic(
        &mut self,
        name: &str,
        floats: bool,
        cells: Vec<(String, &Shape)>,
    ) -> Result<Proposition, LowerError> {
        let mut parameters = Parameters::new();
        let mut passes = false;
        for (cell, held) in cells {
            let term = self.operand(held, Place::Number)?;
            if let Shape::Term(Term::Variable { name: variable, .. }) = held {
                if cell == OUTPUT {
                    passes = self.passed.contains(variable) || self.once.contains(variable);
                    self.numbers.insert(variable.clone());
                } else if floats {
                    self.divided.insert(variable.clone());
                }
            }
            parameters.insert(cell, term);
        }
        if floats {
            parameters = self.quotient(parameters)?;
        }
        // The result is compared with what the rest of the rule reads by an
        // equality, unless the rule has one already or reads it nowhere.
        if !self.negated
            && !passes
            && let Some(is) = parameters.get(OUTPUT).cloned()
            && is.name().is_some()
        {
            let made = EngineTerm::<Any>::var(self.fresh());
            self.holds(Equality::new(is, made.clone()));
            parameters.insert(OUTPUT.into(), made);
        }
        apply(name, parameters)
    }

    /// The operands of a quotient, each read as a float, where the division is
    /// one at all. A whole zero divides nothing, however it is written, and a
    /// float zero gives an infinity.
    ///
    /// Where the quotient must hold, the engine's quotient of `1` by the
    /// divisor stands beside it, which answers of every divisor but a whole
    /// zero. In an `unless` nothing can stand beside it, so the quotient is
    /// asked only where a zero could not matter: by a divisor that is written
    /// out, or of a result that is, an infinity being none.
    fn quotient(&mut self, mut parameters: Parameters) -> Result<Parameters, LowerError> {
        let cell = |name: &str| {
            parameters
                .get(name)
                .cloned()
                .unwrap_or_else(EngineTerm::blank)
        };
        let (of, by, is) = (cell("of"), cell("by"), cell(OUTPUT));
        let whole = |number: u128| EngineTerm::<Any>::Constant(Value::UnsignedInt(number));
        let zero = by
            .as_constant()
            .is_some_and(|by| by.same_number(&Value::UnsignedInt(0)));
        if self.negated {
            if zero {
                parameters.insert("of".into(), whole(1));
                parameters.insert("by".into(), whole(0));
                parameters.insert(OUTPUT.into(), EngineTerm::blank());
                return Ok(parameters);
            }
            let finite = match is.as_constant() {
                Some(Value::UnsignedInt(_) | Value::SignedInt(_)) => true,
                Some(Value::Float(is)) => is.is_finite(),
                _ => false,
            };
            if !by.is_constant() && !finite {
                return Err(LowerError::QuotientInUnless);
            }
        } else {
            let mut beside = Parameters::new();
            beside.insert("of".into(), whole(1));
            beside.insert("by".into(), if zero { whole(0) } else { by.clone() });
            beside.insert(OUTPUT.into(), EngineTerm::var(self.fresh()));
            let beside = apply(QUOTIENT, beside)?;
            self.quotients.push(beside);
        }
        let of = self.as_float(of);
        let by = self.as_float(by);
        parameters.insert("of".into(), of);
        parameters.insert("by".into(), by);
        Ok(parameters)
    }

    /// `operand` through a variable of every type but the whole numbers, which
    /// reads a number as a float and any other value as it is. It stands with
    /// what must hold for a quotient that must not as well: it leaves out no
    /// row.
    fn as_float(&mut self, operand: EngineTerm<Any>) -> EngineTerm<Any> {
        if operand.is_blank() {
            return operand;
        }
        let whole = Primitive::singleton(ValueType::UnsignedInt)
            .union(Primitive::singleton(ValueType::SignedInt));
        let name = self.fresh();
        let equal = Equality::new(
            EngineTerm::typed_var(name.clone(), Kind::Primitive(Primitive::ANY.without(whole))),
            operand,
        );
        self.quotients
            .push(constraint::Constraint::Equality(equal).into());
        EngineTerm::var(name)
    }

    /// `({:value ?0 :default ?1} coalesce ?2)`, its arguments in their cells
    /// ([`in_cells`]).
    fn coalesce(&mut self, formula: &Formula) -> Result<Proposition, LowerError> {
        let name = || formula.name.clone();
        let Shape::Record {
            entries,
            each: None,
            rest: None,
        } = &formula.input
        else {
            return Err(LowerError::MissingCell {
                formula: name(),
                cell: "source".into(),
            });
        };
        let (mut source, mut fallback) = (None, None);
        for (key, held) in entries {
            let cell = cell(key)?;
            let place = match cell.as_str() {
                "source" => &mut source,
                "fallback" => &mut fallback,
                _ => {
                    return Err(LowerError::UnknownCell {
                        formula: name(),
                        cell,
                        cells: "source, fallback".into(),
                    });
                }
            };
            *place = Some(match held {
                // The engine's cell holds a term. An equality beside it builds
                // what holds a set; anything else is written as that equality,
                // which gives a rule one spelling.
                held if !self.negated && holds_set(held) => {
                    let built = EngineTerm::<Any>::var(self.fresh());
                    let pattern = pattern(held, Sets::Built)?;
                    self.holds(Equality::between(Pattern::from(built.clone()), pattern));
                    built
                }
                held => self.operand(held, Place::Coalesced)?,
            });
        }
        let given = |cell: &str, held: Option<EngineTerm<Any>>| {
            held.ok_or_else(|| LowerError::MissingCell {
                formula: name(),
                cell: cell.into(),
            })
        };
        let source = given("source", source)?;
        let fallback = given("fallback", fallback)?;
        // The engine reads what it gives through the type said there and drops
        // a row whose value is of another. A premise of the type beside it
        // would hold the source and the fallback to it as well.
        let is = match &formula.output {
            Shape::Term(Term::Variable {
                name,
                kind: Some(kind),
            }) => EngineTerm::<Any>::typed_var(named(name), kind_of(kind)?),
            Shape::Term(Term::Blank { kind: Some(kind) }) => {
                EngineTerm::<Any>::blank().with_kind(kind_of(kind)?)
            }
            output => self.operand(output, Place::Coalesced)?,
        };
        Ok(constraint::Constraint::Coalesce(Coalesce::new(source, fallback, is)).into())
    }

    /// `equality`, among what must hold.
    fn holds(&mut self, equality: Equality) {
        self.when
            .push(constraint::Constraint::Equality(equality).into());
    }

    /// `shape` where the engine takes one: a term, or a record, a tuple or a
    /// list.
    fn side(&mut self, shape: &Shape) -> Result<Pattern, LowerError> {
        match shape {
            Shape::Term(term) => self.term(term).map(Pattern::from),
            Shape::Optional(_) => misplaced(Place::Optional, shape),
            shape => pattern(shape, Sets::Parted).map(settled),
        }
    }

    /// `shape` where the engine takes a term alone.
    fn operand(&mut self, shape: &Shape, place: Place) -> Result<EngineTerm<Any>, LowerError> {
        match shape {
            Shape::Term(term) => self.term(term),
            other => misplaced(place, other),
        }
    }

    /// `term` where the engine reads no type of it: a type it says is a premise
    /// beside it.
    fn term(&mut self, term: &Term) -> Result<EngineTerm<Any>, LowerError> {
        let (lowered, kind) = match term {
            Term::Constant(value) | Term::Number { value, .. } => {
                return Ok(EngineTerm::Constant(held(value)));
            }
            Term::Blank { kind: None } => return Ok(EngineTerm::blank()),
            Term::Variable { name, kind } => (EngineTerm::<Any>::var(named(name)), kind),
            Term::Blank { kind } => (EngineTerm::var(self.fresh()), kind),
        };
        if let Some(kind) = kind {
            if self.negated {
                return Err(LowerError::TypedInUnless(Found::from(term).0));
            }
            self.when.push(typed(lowered.clone(), kind_of(kind)?));
        }
        Ok(lowered)
    }

    fn write(&mut self, write: &Write, verb: Verb) -> Result<write::Write, LowerError> {
        let mut names = BTreeSet::new();
        write.name(&mut names);
        // A value that may be missing always is where no premise gives it. A
        // rule over a concept says so of an optional field it leaves out: the
        // field is still one of the concept it writes.
        if let Written::Each(Shape::Optional(held)) = &write.is
            && let Shape::Term(Term::Variable { name, .. }) = &**held
        {
            names.remove(name);
        }
        if let Some(name) = names.difference(&self.bound).next() {
            return Err(LowerError::UnboundInWrite(name.clone()));
        }
        let of = match entity(&write.of)? {
            // Of no type, as the engine spells the entity of a write.
            EngineTerm::Variable {
                name: Some(name), ..
            } => EngineTerm::<Any>::var(name),
            EngineTerm::Variable { name: None, .. } => {
                return misplaced(Place::Written, &write.of);
            }
            constant => EngineTerm::from(constant),
        };
        let layer = match (&write.layer, verb) {
            (Layer::Unsaid, Verb::Conclude) => None,
            // Where a write that says no layer is. The engine says it so, and
            // finds a command by the concept that says no layer.
            (Layer::Named(layer), _) if *layer == memory_layer() => None,
            (Layer::Named(layer), Verb::Assert | Verb::Retract) => {
                if verb == Verb::Retract && layer.as_str().starts_with(CHANNEL) {
                    return Err(LowerError::RetractsCommand);
                }
                Some(EngineTerm::<Entity>::from(layer.clone()))
            }
            (Layer::Named(layer), Verb::Conclude) if is_layer(layer) && !is_channel(layer) => {
                Some(EngineTerm::<Entity>::from(layer.clone()))
            }
            (Layer::Variable(name), _) => Some(EngineTerm::var(named(name))),
            (layer, _) => return misplaced(Place::Layer, layer),
        };
        let cardinality = match write.pick {
            Pick::One => Cardinality::One,
            Pick::Many => Cardinality::Many,
            pick => return misplaced(Place::Pick, pick),
        };
        let (the, key) = match &write.the {
            The::Relation(relation) => (Attribute::Relation(related(relation)?), None),
            The::Entry {
                domain,
                name,
                position,
            } => (
                Attribute::collection(domain.clone(), keyed(*position)),
                Some(entry_key(name, *position)?),
            ),
        };
        let (value, optional) = match &write.is {
            Written::Each(Shape::Optional(inner)) => match &**inner {
                Shape::Term(Term::Variable { .. } | Term::Constant(_) | Term::Number { .. }) => {
                    (&**inner, true)
                }
                other => return misplaced(Place::Optional, other),
            },
            Written::Each(shape) => (shape, false),
            Written::Fold(_) if verb != Verb::Conclude => {
                return Err(LowerError::FoldInInduction);
            }
            Written::Fold(fold) => {
                return self.folded(fold, (the, layer), key, cardinality, of);
            }
        };
        let (is, kind) = match value {
            Shape::Term(Term::Blank { kind: None }) if verb == Verb::Retract => {
                (EngineTerm::<Any>::blank().into(), None)
            }
            Shape::Term(Term::Blank {
                kind: Some(Said::Type(word)),
            }) if verb == Verb::Retract => {
                (EngineTerm::<Any>::blank().into(), Some(word.value_type()))
            }
            Shape::Term(term) => match term {
                Term::Variable { name, kind } => {
                    let of = EngineTerm::<Any>::var(named(name));
                    let kind = match kind {
                        None => None,
                        Some(Said::Type(word)) => Some(word.value_type()),
                        // The type a write says is one the engine has a name
                        // for, so that it is one of the cases, or such a
                        // record, is a premise.
                        Some(said @ (Said::Cases(_) | Said::Record(_))) => {
                            self.when.push(typed(of.clone(), kind_of(said)?));
                            Some(match said {
                                Said::Record(_) => ValueType::Map,
                                _ => ValueType::Entity,
                            })
                        }
                    };
                    (Pattern::from(of), kind)
                }
                Term::Constant(value) => {
                    let value = held(value);
                    let kind = carried(&value);
                    (value.into(), kind)
                }
                Term::Number { kind, value } => {
                    let Some(number) = kind.held(value) else {
                        let found = format!("({kind} {})", shown(value));
                        return Err(LowerError::NotHeld(found));
                    };
                    (held(&number).into(), Some(kind.value_type()))
                }
                blank => return misplaced(Place::Written, blank),
            },
            shape => {
                let pattern = pattern(shape, Sets::Built)?;
                if pattern.has_blank() {
                    return misplaced(Place::Written, shape);
                }
                (pattern, None)
            }
        };
        let mut attribute = AttributeDescriptor::over(the, "", cardinality, kind);
        if !write.among.is_empty() {
            attribute = attribute.with_domain(write.among.clone());
        }
        if let Some(layer) = layer {
            attribute = attribute.in_layer(layer);
        }
        let mut lowered = write::Write::new(attribute, of, is);
        lowered.key = key;
        lowered.optional = optional;
        Ok(lowered)
    }

    /// A write of `fold`. What `distinct` gathers is every value of the
    /// relation, so that write stands beside others however it is picked.
    fn folded(
        &mut self,
        fold: &Fold,
        (the, layer): (Attribute, Option<EngineTerm<Entity>>),
        key: Option<EngineTerm<Any>>,
        cardinality: Cardinality,
        of: EngineTerm<Any>,
    ) -> Result<write::Write, LowerError> {
        let mut fits = None;
        let (apply, of_each, by, cardinality) = match fold {
            Fold::Count(of) => (Aggregator::Count, of, None, cardinality),
            Fold::Distinct(of) => (Aggregator::Distinct, of, None, Cardinality::Many),
            Fold::List { of, by } => (Aggregator::List, of, Some(by), cardinality),
            Fold::Pick {
                greatest,
                of,
                by,
                fits: held,
            } => {
                let held = held.as_ref().map(|held| pattern(held, Sets::Parted));
                fits = held.transpose()?;
                let apply = match greatest {
                    true => Aggregator::Max,
                    false => Aggregator::Min,
                };
                (apply, of, by.as_ref(), cardinality)
            }
        };
        let mut variable = |term: &Term| match term {
            Term::Variable { .. } => self.term(term),
            other => misplaced(Place::Folded, other),
        };
        let is = variable(of_each)?;
        let by = by.map(variable).transpose()?;
        let mut attribute = AttributeDescriptor::over(the, "", cardinality, None);
        if let Some(layer) = layer {
            attribute = attribute.in_layer(layer);
        }
        let mut lowered =
            write::Write::new(attribute, of, is).folded(write::Fold { apply, by, fits });
        lowered.key = key;
        Ok(lowered)
    }
}

/// Whether `name` is one that lowering made for a variable the definition does
/// not have.
pub(super) fn is_made(name: &str) -> bool {
    let number = name
        .strip_prefix("?[")
        .and_then(|name| name.strip_suffix(']'));
    number.is_some_and(|number| number.bytes().all(|byte| byte.is_ascii_digit()))
}

/// The name the engine knows the definition's variable `name` by: none the
/// engine makes itself starts so.
fn named(name: &str) -> String {
    format!("?{name}")
}

fn typed(of: EngineTerm<Any>, kind: Kind) -> Proposition {
    constraint::Constraint::TypeOf(constraint::TypeOf::new(of, kind)).into()
}

/// Whether `said` is the type `kind`.
fn is_type(said: &Said, kind: ValueType) -> bool {
    matches!(said, Said::Type(word) if word.value_type() == kind)
}

/// What the engine reads a term said to be `said` as.
fn kind_of(said: &Said) -> Result<Kind, LowerError> {
    match said {
        Said::Type(word) => Ok(word.value_type().into()),
        Said::Cases(cases) => Kind::from(ValueType::Entity)
            .with_among(cases.iter().cloned())
            .ok_or(LowerError::NoCase),
        Said::Record(members) if members.is_empty() => Err(LowerError::NoMember),
        Said::Record(members) => {
            let members = members.iter().map(|member| {
                let held = match &member.kind {
                    Some(said) => kind_of(said)?,
                    None => Kind::Primitive(Primitive::ALL),
                };
                let held = match member.optional {
                    true => held.optional(),
                    false => held,
                };
                Ok((member.key.clone(), held))
            });
            let members = members.collect::<Result<Vec<_>, LowerError>>()?;
            Ok(Kind::record(members)?)
        }
    }
}

/// The cells `formula` gives, where it gives several by name: those of the
/// tree's own nodes and those that part a key do. None of what answers with one
/// value, nor of a name the engine has no formula for.
pub(super) fn given_by_name(formula: &Formula) -> Option<Vec<String>> {
    let name = engine_name(formula).filter(|name| *name != COALESCE)?;
    let schema = schema_of(name).filter(|schema| !schema.contains(OUTPUT))?;
    let given = schema
        .iter()
        .filter(|(_, field)| !field.requirement().is_required());
    Some(given.map(|(cell, _)| cell.clone()).collect())
}

/// The one cell `formula` takes, where it takes one alone: what stands bare
/// for it. None of `entity/from`, which is given a record itself, nor of a name
/// the engine has no formula for.
pub(super) fn one_taken(formula: &Formula) -> Option<String> {
    let name = engine_name(formula).filter(|name| *name != ENTITY_FROM && *name != COALESCE)?;
    let schema = schema_of(name)?;
    match required(&schema).as_slice() {
        [one] => Some(one.to_string()),
        _ => None,
    }
}

/// The cells of the engine's `name`. `None` where it has nothing of the name.
fn schema_of(name: &str) -> Option<Cow<'static, Schema>> {
    match resolver(name) {
        Some(resolver) => Some(Cow::Owned(resolver.schema())),
        None => FormulaQuery::registered_as(name).map(Cow::Borrowed),
    }
}

/// `formula` with its arguments by the engine's cells, where they are written
/// otherwise ([`arguments`]), each of them given and no other. `None` where
/// they have the names of their cells.
fn in_cells(formula: &Formula) -> Result<Option<Formula>, LowerError> {
    let Some(arguments) = arguments(&formula.name) else {
        return Ok(None);
    };
    let other = || LowerError::Arguments {
        formula: formula.name.clone(),
        takes: arguments.spelled("?a", "?b"),
        found: spelled_shape(&formula.input),
    };
    let given = match (&arguments, &formula.input) {
        (Arguments::Listed(_), Shape::Tuple(Items { first, rest: None })) => first.clone(),
        (Arguments::Listed(_), Shape::Term(Term::Constant(Value::Composite(held))))
            if held.is_tuple() =>
        {
            let items = held.items();
            items
                .map(|item| Shape::Term(Term::Constant(item)))
                .collect()
        }
        (
            Arguments::Named(names),
            Shape::Record {
                entries,
                each: None,
                rest: None,
            },
        ) if entries.len() == names.len() => {
            let held = |name: &str| {
                let mut entries = entries.iter();
                entries.find_map(|(key, held)| match key {
                    Value::String(key) if key == name => Some(held.clone()),
                    _ => None,
                })
            };
            names.iter().filter_map(|(name, _)| held(name)).collect()
        }
        _ => return Err(other()),
    };
    let [first, second]: [Shape; 2] = given.try_into().map_err(|_| other())?;
    if matches!(first, Shape::Spread(_)) || matches!(second, Shape::Spread(_)) {
        return Err(other());
    }
    let [one, two] = arguments.cells();
    Ok(Some(Formula {
        input: Shape::Record {
            entries: vec![
                (Value::String(one.into()), first),
                (Value::String(two.into()), second),
            ],
            each: None,
            rest: None,
        },
        ..formula.clone()
    }))
}

/// The cells of `schema` that have to be given.
fn required(schema: &Schema) -> Vec<&str> {
    schema
        .iter()
        .filter(|(cell, field)| *cell != OUTPUT && field.requirement().is_required())
        .map(|(cell, _)| cell.as_str())
        .collect()
}

/// The resolver `name`, of nothing yet. What the notation supplies is one no
/// rule may hold.
fn resolver(name: &str) -> Option<ResolverQuery> {
    let tree = name.starts_with("tree/");
    tree.then(|| serde_json::from_value(serde_json::json!({ "assert": name, "where": {} })).ok())
        .flatten()
}

fn picked(pick: Pick) -> (Cardinality, Option<Selective>) {
    match pick {
        Pick::One => (Cardinality::One, None),
        Pick::Many => (Cardinality::Many, None),
        Pick::Max => (Cardinality::One, Some(Selective::Max)),
        Pick::Min => (Cardinality::One, Some(Selective::Min)),
    }
}

/// The layer a fact is read in.
fn read_in(layer: &Layer) -> EngineTerm<Entity> {
    match layer {
        Layer::Named(layer) => layer.clone().into(),
        Layer::Unsaid => EngineTerm::blank(),
        Layer::Variable(name) => EngineTerm::var(named(name)),
    }
}

/// The variable whose fact `fact` is, where it can be read with others of it.
fn about(fact: &Fact) -> Option<&str> {
    match fact {
        Fact {
            of: Term::Variable { name, kind: None },
            the: The::Relation(_),
            is,
            deduced: None,
            ..
        } if !matches!(is, Shape::Optional(_)) => Some(name),
        _ => None,
    }
}

/// The facts an effect on `on` fires on among `members`, by the variable they
/// are of, where there are several. Two of one relation are not read together:
/// a fact that fires the effect would be taken for both.
fn beside<'a>(members: &'a [Member], on: &[Relation]) -> BTreeMap<&'a str, Vec<&'a Fact>> {
    let mut beside: BTreeMap<&str, Vec<&Fact>> = BTreeMap::new();
    for member in members {
        if let Member::Holds(Premise::Fact(fact)) = member
            && let Some(of) = about(fact)
            && (on.is_empty() || matches!(&fact.the, The::Relation(the) if on.contains(the)))
        {
            let facts = beside.entry(of).or_default();
            if facts.iter().all(|other| other.the != fact.the) {
                facts.push(fact);
            }
        }
    }
    beside.retain(|_, facts| facts.len() > 1);
    beside
}

/// The variables that stand in more than one of `premises`.
fn shared(premises: &[Premise]) -> BTreeSet<String> {
    let (mut once, mut again) = (BTreeSet::new(), BTreeSet::new());
    for premise in premises {
        let mut names = BTreeSet::new();
        premise.name(&mut names);
        again.extend(names.intersection(&once).cloned());
        once.extend(names);
    }
    again
}

/// A fact as a field of a concept.
struct Field<'a> {
    the: Attribute,
    cardinality: Cardinality,
    pick: Option<Selective>,
    among: &'a [Value],
    layer: EngineTerm<Entity>,
    is: &'a Shape,
    key: Option<EngineTerm<Any>>,
}

/// The premise that reads `fields` of `of` as one concept.
fn concept_of(of: EngineTerm<Entity>, fields: Vec<Field<'_>>) -> Result<Proposition, LowerError> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), of.into());
    let mut with = Vec::with_capacity(fields.len());
    for (at, field) in fields.into_iter().enumerate() {
        let (name, slot) = (format!("value-{at}"), format!("layer-{at}"));
        // The type said of the whole value is the relation's.
        let (kind, is) = match field.is {
            Shape::Term(Term::Variable {
                name,
                kind: Some(Said::Type(word)),
            }) => (
                Some(word.value_type()),
                EngineTerm::<Any>::var(named(name)).into(),
            ),
            Shape::Term(Term::Blank {
                kind: Some(Said::Type(word)),
            }) => (Some(word.value_type()), EngineTerm::<Any>::blank().into()),
            // A value written out is elected among those of its type.
            Shape::Term(Term::Constant(value)) => {
                let value = held(value);
                (read_type(&value), value.into())
            }
            is => (None, pattern(is, Sets::Parted)?),
        };
        terms.set(name.clone(), is);
        if let Some(key) = field.key {
            terms.insert(Attribute::key_operand(&name), key);
        }
        // What is picked by its rank is picked among every value.
        let cardinality = match field.pick {
            Some(_) => Cardinality::Many,
            None => field.cardinality,
        };
        let mut attribute = AttributeDescriptor::over(field.the, "", cardinality, kind);
        if !field.among.is_empty() {
            attribute = attribute.with_domain(field.among.to_vec());
        }
        match field.layer {
            EngineTerm::Variable { name: None, .. } => {}
            EngineTerm::Variable { .. } => {
                attribute = attribute.in_layer(EngineTerm::var(slot.as_str()));
                terms.insert(slot, field.layer.into());
            }
            layer => attribute = attribute.in_layer(layer),
        }
        let mut read = ConceptFieldDescriptor::required(attribute);
        if let Some(pick) = field.pick {
            read = read.picking(pick)?;
        }
        with.push((name, read));
    }
    Ok(ConceptQuery {
        predicate: ConceptDescriptor::try_from(with)?,
        terms,
    }
    .into())
}

fn apply(name: &str, parameters: Parameters) -> Result<Proposition, LowerError> {
    let shapes: Vec<(String, Pattern)> = parameters
        .shapes()
        .map(|(cell, pattern)| (cell.clone(), pattern.clone()))
        .collect();
    let formula = FormulaQuery::named(name, parameters.plain())
        .ok_or_else(|| LowerError::UnknownFormula(name.into()))??;
    Ok(Shaped::formula(formula, shapes)?)
}

/// The cell `key` names.
fn cell(key: &Value) -> Result<String, LowerError> {
    match key {
        Value::String(name) => Ok(name.clone()),
        other => misplaced(Place::Key, other),
    }
}

/// `relation` as the engine reads and writes it.
fn related(relation: &Relation) -> Result<attribute::Relation, LowerError> {
    attribute::Relation::validate(relation.as_str()).map_err(|error| LowerError::Relation {
        relation: relation.to_string(),
        reason: error.to_string(),
    })?;
    Ok(relation.clone().into())
}

fn keyed(position: bool) -> Keyed {
    match position {
        true => Keyed::Sequence,
        false => Keyed::Dictionary,
    }
}

/// The key of one entry.
fn entry_key(name: &Term, position: bool) -> Result<EngineTerm<Any>, LowerError> {
    match name {
        Term::Variable { name, kind: None } => Ok(EngineTerm::var(named(name))),
        Term::Constant(key @ Value::String(text))
            if !position || Position::try_from(text.as_str()).is_ok() =>
        {
            Ok(EngineTerm::Constant(key.clone()))
        }
        other => misplaced(Place::Key, other),
    }
}

/// The entity of a fact, which is of the type an entity is said to be.
fn entity(term: &Term) -> Result<EngineTerm<Entity>, LowerError> {
    let entity = |kind: &Option<Said>| {
        kind.as_ref()
            .is_none_or(|kind| is_type(kind, ValueType::Entity))
    };
    match term {
        Term::Variable { name, kind } if entity(kind) => Ok(EngineTerm::var(named(name))),
        Term::Blank { kind } if entity(kind) => Ok(EngineTerm::blank()),
        Term::Constant(Value::Entity(entity)) => Ok(entity.clone().into()),
        other => misplaced(Place::Entity, other),
    }
}

/// Whether each variable said to be of whole numbers can be the number a `=`
/// ties it to, itself or through others: `4.3` is no integer and `-4` no
/// natural. A type of floats has its nearest to any number, and what is no
/// number is refused where the rule is typed.
fn fits(members: &[Member]) -> Result<(), LowerError> {
    let premises = || {
        members.iter().filter_map(|member| match member {
            Member::Holds(premise) => Some(premise),
            Member::Unless(_) => None,
        })
    };
    let equal = || {
        premises().filter_map(|premise| match premise {
            Premise::Constraint(Constraint {
                left: Shape::Term(left),
                is: Comparison::Equal,
                right: Shape::Term(right),
            }) => Some((left, right)),
            _ => None,
        })
    };
    let mut numbers: BTreeMap<&str, Vec<&Value>> = BTreeMap::new();
    let mut ties: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    for sides in equal() {
        match sides {
            (Term::Variable { name, .. }, Term::Constant(value))
            | (Term::Constant(value), Term::Variable { name, .. })
                if value.number().is_some() =>
            {
                numbers.entry(name).or_default().push(value);
            }
            (Term::Variable { name: one, .. }, Term::Variable { name: other, .. }) => {
                ties.entry(one).or_default().push(other);
                ties.entry(other).or_default().push(one);
            }
            _ => {}
        }
    }
    if numbers.is_empty() {
        return Ok(());
    }
    let mut said: BTreeMap<String, BTreeSet<ValueType>> = BTreeMap::new();
    for premise in premises() {
        premise.terms(&mut |term| {
            if let Term::Variable {
                name,
                kind: Some(Said::Type(word)),
            } = term
                && let kind = word.value_type()
                && matches!(
                    kind.storage(),
                    ValueType::UnsignedInt | ValueType::SignedInt
                )
            {
                said.entry(name.clone()).or_default().insert(kind);
            }
        });
    }
    // Every number of the variables tied together is held to every type said
    // of one of them, and of those that do not fit the least is named, so that
    // what is refused, and as what, goes by no order.
    let mut refused: Option<(String, String, &str)> = None;
    let mut reached: BTreeSet<&str> = BTreeSet::new();
    for start in numbers.keys() {
        let mut together = Vec::new();
        let mut next = vec![*start];
        while let Some(name) = next.pop() {
            if reached.insert(name) {
                together.push(name);
                next.extend(ties.get(name).into_iter().flatten());
            }
        }
        let held = || {
            together
                .iter()
                .filter_map(|name| numbers.get(name))
                .flatten()
        };
        for name in &together {
            for kind in said.get(*name).into_iter().flatten() {
                for number in held() {
                    let viewed = (*number).clone().viewed_as(*kind);
                    if viewed.and_then(|viewed| viewed.number()) == number.number() {
                        continue;
                    }
                    let word = super::TypeWord::new(*kind).map(|word| word.to_string());
                    let found = (word.unwrap_or_default(), shown(number), *name);
                    if refused.as_ref().is_none_or(|least| found < *least) {
                        refused = Some(found);
                    }
                }
            }
        }
    }
    refused.map_or(Ok(()), |(kind, number, name)| {
        Err(LowerError::NotOfType {
            name: name.into(),
            kind,
            number,
        })
    })
}

/// `value` as the stored form gives it back: a number is held by what it is
/// and not by its type, so `5.0` is `5`. A rule read back is then the rule its
/// author's was. The engine's rule holds a whole number of 64 bits at most, so
/// one past them is a float where a float is that number, as `1e30` is, and a
/// decimal of its digits where none is.
fn held(value: &Value) -> Value {
    let number = matches!(
        value,
        Value::UnsignedInt(_) | Value::SignedInt(_) | Value::Float(_) | Value::Decimal(_)
    );
    let given = number
        .then(|| Composite::list([value.clone()]).ok()?.item(0))
        .flatten()
        .unwrap_or_else(|| value.clone());
    let float = match given {
        Value::UnsignedInt(whole) if u64::try_from(whole).is_err() => whole as f64,
        Value::SignedInt(whole) if i64::try_from(whole).is_err() => whole as f64,
        _ => return given,
    };
    let float = Value::Float(float);
    if float.same_number(&given) {
        float
    } else {
        let digits = given.number().map(Value::decimal);
        digits.and_then(Result::ok).unwrap_or(given)
    }
}

/// Whether `value` is a whole number, however it is held.
fn whole(value: &Value) -> bool {
    match value {
        Value::UnsignedInt(_) | Value::SignedInt(_) => true,
        Value::Float(float) => float.fract() == 0.0,
        _ => false,
    }
}

/// The type a constant written says its relation is of. A number says none: a
/// definition says the type of one, `(integer 4)`, where its relation has one.
/// Nor does a map, a tuple, a list or a set, which is found by its shape.
fn carried(value: &Value) -> Option<ValueType> {
    match value {
        Value::String(_)
        | Value::Boolean(_)
        | Value::Entity(_)
        | Value::Symbol(_)
        | Value::Bytes(_)
        | Value::Record(_) => Some(ValueType::from(value)),
        Value::UnsignedInt(_)
        | Value::SignedInt(_)
        | Value::Float(_)
        | Value::Decimal(_)
        | Value::Composite(_) => None,
    }
}

/// The type a constant is read through: its own, and of a number every
/// number's, since one finds what is that number whichever type holds it.
fn read_type(value: &Value) -> Option<ValueType> {
    carried(value).or_else(|| value.data_type().is_number().then_some(ValueType::Number))
}

/// `pattern`, a value where it holds no variable.
fn settled(pattern: Pattern) -> Pattern {
    match pattern {
        Pattern::Term(_) => pattern,
        pattern => match pattern.as_value() {
            Some(value) => value.into(),
            None => pattern,
        },
    }
}

/// What a set in a shape is.
#[derive(Clone, Copy)]
enum Sets {
    /// One that is read: its parts say which members each takes.
    Parted,
    /// One that is written: the set of what its parts are.
    Built,
}

/// `shape` as the engine takes a value apart by it or makes one of it. A
/// record that says no rest is its entries alone, as a tuple is its items.
fn pattern(shape: &Shape, sets: Sets) -> Result<Pattern, LowerError> {
    pattern_in(shape, sets, false)
}

/// [`pattern`], of a shape that stands under a quasiquote where `quoted`: a
/// member that may be absent is a list there, `(option ?0)` under its key.
fn pattern_in(shape: &Shape, sets: Sets, quoted: bool) -> Result<Pattern, LowerError> {
    let quoted = quoted || matches!(shape, Shape::List(_) | Shape::Set(_));
    let pattern = |held: &Shape, sets| pattern_in(held, sets, quoted);
    let member = |held: &Shape| match held {
        Shape::List(items) if quoted => match (missing(items), &items.rest) {
            (Some(term), None) => pattern(&Shape::Optional(Box::new(term.clone())), sets),
            _ => pattern(held, sets),
        },
        held => pattern(held, sets),
    };
    let each = |held: &[Shape]| {
        let held = held.iter().map(|held| pattern(held, sets));
        held.collect::<Result<Vec<_>, _>>()
    };
    let sequence = |items: &Items, make: fn(Vec<Pattern>) -> ListPattern| {
        // `...` before a part stands once at most ([`of_syntax`]), and what is
        // after it are the last items.
        let run = items.first.iter().enumerate();
        let mut run = run.filter_map(|(at, held)| match held {
            Shape::Spread(held) => Some((at, held)),
            _ => None,
        });
        let list = match (run.next(), &items.rest) {
            (Some((at, held)), _) => {
                let list = make(each(&items.first[..at])?).with_each(pattern(held, sets)?);
                match &items.first[at + 1..] {
                    [] => list,
                    after => list.with_after(each(after)?),
                }
            }
            (None, Some(run)) => make(each(&items.first)?).with_run(rest(run)?),
            (None, None) => make(each(&items.first)?),
        };
        Ok::<Pattern, LowerError>(list.into())
    };
    Ok(match shape {
        Shape::Term(term) => leaf(term)?.into(),
        Shape::Set(parts) => {
            let parts = parts.iter().map(|part| {
                Ok(match part {
                    Shape::Spread(held) => SetPart::run(pattern(held, sets)?),
                    part => SetPart::one(pattern(part, sets)?),
                })
            });
            let parts = parts.collect::<Result<Vec<_>, LowerError>>()?;
            Pattern::Set(match sets {
                Sets::Parted => SetPattern::new(parts)?,
                Sets::Built => SetPattern::of(parts),
            })
        }
        Shape::Spread(_) => return of_syntax_alone(OfSyntax::Spread, spelled_shape(shape)),
        Shape::Record {
            entries,
            each,
            rest: run,
        } => {
            if each.is_some() {
                return of_syntax_alone(OfSyntax::Entry, spelled_shape(shape));
            }
            let map = MapPattern::new(
                entries
                    .iter()
                    .map(|(key, held)| Ok((key.clone(), member(held)?)))
                    .collect::<Result<Vec<_>, LowerError>>()?,
            )?;
            match run {
                Some(run) => match &**run {
                    Shape::Term(run) => map.with_rest(rest(run)?),
                    _ => return of_syntax_alone(OfSyntax::Entry, spelled_shape(shape)),
                },
                None => map,
            }
            .into()
        }
        Shape::Tuple(items) => sequence(items, ListPattern::tuple)?,
        Shape::List(items) => sequence(items, ListPattern::new)?,
        Shape::Optional(inner) => match &**inner {
            // One of a type or none at all, and which is not asked.
            Shape::Term(Term::Blank { kind }) => {
                EngineTerm::blank().with_kind(may_be_absent(kind)?).into()
            }
            Shape::Term(Term::Variable { name, kind }) => {
                EngineTerm::typed_var(named(name), may_be_absent(kind)?).into()
            }
            other => return misplaced(Place::Optional, other),
        },
    })
}

/// Whether `shape` is or holds a set.
fn holds_set(shape: &Shape) -> bool {
    match shape {
        Shape::Term(_) => false,
        Shape::Set(_) => true,
        Shape::Optional(held) | Shape::Spread(held) => holds_set(held),
        Shape::Record { entries, .. } => entries.iter().any(|(_, held)| holds_set(held)),
        Shape::Tuple(items) | Shape::List(items) => items.first.iter().any(holds_set),
    }
}

/// The variable or the blank of `items` where they are `(option ?0)`.
fn missing(items: &Items) -> Option<&Shape> {
    match items.first.as_slice() {
        [
            Shape::Term(Term::Constant(opens)),
            held @ Shape::Term(Term::Variable { .. } | Term::Blank { .. }),
        ] if word::word(opens) == Some(word::OPTION) => Some(held),
        _ => None,
    }
}

/// The kind of a member that is of `kind`, or of any type, or is not there.
fn may_be_absent(kind: &Option<Said>) -> Result<Kind, LowerError> {
    Ok(match kind {
        Some(kind) => kind_of(kind)?.optional(),
        None => Kind::Primitive(Primitive::ANY),
    })
}

/// The variables of `members` that stand, bare, as the result of one formula
/// and as a side of equalities that must hold, and in no other premise: the
/// equalities compare the result with the rest of the rule. A definition made
/// of a rule that was lowered has one for each result.
fn passed(members: &[Member]) -> BTreeSet<String> {
    let bare = |shape: &Shape| match shape {
        Shape::Term(Term::Variable { name, kind: None }) => Some(name.clone()),
        _ => None,
    };
    let (mut made, mut tied, mut read) = (BTreeSet::new(), BTreeSet::new(), BTreeSet::new());
    for member in members {
        match member {
            Member::Holds(Premise::Formula(formula)) => {
                formula.input.name(&mut read);
                match bare(&formula.output) {
                    Some(name) if made.insert(name.clone()) => {}
                    _ => formula.output.name(&mut read),
                }
            }
            Member::Holds(Premise::Constraint(
                constraint @ Constraint {
                    is: Comparison::Equal,
                    ..
                },
            )) => {
                for side in [&constraint.left, &constraint.right] {
                    match bare(side) {
                        Some(name) => {
                            tied.insert(name);
                        }
                        None => side.name(&mut read),
                    }
                }
            }
            _ => member
                .premises()
                .iter()
                .for_each(|premise| premise.name(&mut read)),
        }
    }
    made.retain(|name| tied.contains(name) && !read.contains(name));
    made
}

/// The variables that stand once in all of `members`.
fn once(members: &[Member]) -> BTreeSet<String> {
    let (mut once, mut again) = (BTreeSet::new(), BTreeSet::new());
    for premise in members.iter().flat_map(Member::premises) {
        let mut stands = |name: &String| {
            if !once.insert(name.clone()) {
                again.insert(name.clone());
            }
        };
        if let Premise::Fact(Fact { layer, .. }) | Premise::Gathered(Gathered { layer, .. }) =
            premise
            && let Layer::Variable(name) = layer
        {
            stands(name);
        }
        premise.terms(&mut |term| {
            if let Term::Variable { name, .. } = term {
                stands(name);
            }
        });
    }
    once.retain(|name| !again.contains(name));
    once
}

/// `term` where the engine reads the type it says.
fn leaf(term: &Term) -> Result<EngineTerm<Any>, LowerError> {
    Ok(match term {
        Term::Constant(value) | Term::Number { value, .. } => EngineTerm::Constant(held(value)),
        Term::Variable { name, kind: None } => EngineTerm::var(named(name)),
        Term::Variable {
            name,
            kind: Some(kind),
        } => EngineTerm::typed_var(named(name), kind_of(kind)?),
        Term::Blank { kind: None } => EngineTerm::blank(),
        Term::Blank { kind: Some(kind) } => EngineTerm::blank().with_kind(kind_of(kind)?),
    })
}

/// What takes the parts not named.
fn rest(term: &Term) -> Result<EngineTerm<Any>, LowerError> {
    match term {
        Term::Variable { kind: None, .. } | Term::Blank { kind: None } => leaf(term),
        other => misplaced(Place::Rest, other),
    }
}

impl Premise {
    /// Each term in it.
    fn terms(&self, visit: &mut dyn FnMut(&Term)) {
        match self {
            Premise::Fact(fact) => {
                if let The::Entry { name, .. } = &fact.the {
                    visit(name);
                }
                visit(&fact.of);
                fact.is.terms(visit);
                fact.deduced.iter().for_each(visit);
            }
            Premise::Formula(formula) => {
                formula.input.terms(visit);
                formula.output.terms(visit);
            }
            Premise::Constraint(constraint) => {
                constraint.left.terms(visit);
                constraint.right.terms(visit);
            }
            Premise::Typed(term) | Premise::Node { of: term, .. } => visit(term),
            Premise::Gathered(gathered) => {
                if let The::Entry { name, .. } = &gathered.the {
                    visit(name);
                }
                visit(&gathered.of);
                gathered.is.terms().into_iter().for_each(visit);
            }
            // Its other variables are its own.
            Premise::Collected(held) => {
                held.per.iter().for_each(&mut *visit);
                visit(&held.gives);
            }
        }
    }

    /// Adds the names of its variables to `into`.
    pub(super) fn name(&self, into: &mut BTreeSet<String>) {
        if let Premise::Fact(Fact { layer, .. }) | Premise::Gathered(Gathered { layer, .. }) = self
        {
            layer.name(into);
        }
        self.terms(&mut |term| term.name(into));
    }
}

impl Write {
    pub(super) fn name(&self, into: &mut BTreeSet<String>) {
        self.layer.name(into);
        self.the.name(into);
        self.of.name(into);
        match &self.is {
            Written::Each(shape) => shape.name(into),
            Written::Fold(fold) => fold.terms().into_iter().for_each(|term| term.name(into)),
        }
    }
}

impl Layer {
    fn name(&self, into: &mut BTreeSet<String>) {
        if let Layer::Variable(name) = self {
            into.insert(name.clone());
        }
    }
}

impl The {
    fn name(&self, into: &mut BTreeSet<String>) {
        if let The::Entry { name, .. } = self {
            name.name(into);
        }
    }
}

impl Term {
    fn name(&self, into: &mut BTreeSet<String>) {
        if let Term::Variable { name, .. } = self {
            into.insert(name.clone());
        }
    }
}

impl Shape {
    /// Each term in it.
    fn terms(&self, visit: &mut dyn FnMut(&Term)) {
        match self {
            Shape::Term(term) => visit(term),
            Shape::Record {
                entries,
                each,
                rest,
            } => {
                entries.iter().for_each(|(_, held)| held.terms(visit));
                if let Some((key, held)) = each.as_deref() {
                    visit(key);
                    held.terms(visit);
                }
                rest.iter().for_each(|rest| rest.terms(visit));
            }
            Shape::Tuple(items) | Shape::List(items) => {
                items.first.iter().for_each(|held| held.terms(visit));
                items.rest.iter().for_each(visit);
            }
            Shape::Set(parts) => parts.iter().for_each(|held| held.terms(visit)),
            Shape::Spread(inner) | Shape::Optional(inner) => inner.terms(visit),
        }
    }

    pub(super) fn name(&self, into: &mut BTreeSet<String>) {
        self.terms(&mut |term| term.name(into));
    }
}

#[cfg(test)]
mod tests;
