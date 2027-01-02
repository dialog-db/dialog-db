//! A rule built in Rust to a [`Definition`].
//!
//! The premises are taken as their author wrote them, not as the analysis
//! leaves them. Two things are said another way than they were written:
//!
//! - A premise over a concept is the facts it reads: one for each required
//!   field, whether the premise binds it or not, one for each optional field
//!   it binds, and those of the concept a field's value conforms to.
//! - A type a fact already gives a variable is not said of it again. In Rust
//!   a variable carries its type wherever it stands.
//! - The type of a part of a list is a premise beside it, since what stands
//!   in a list is data. Of a write too: the engine builds what a write holds
//!   by a premise of the body.
//!
//! A number says the type of the relation it is read from or written to, as a
//! variable there does, and a constant that type does not have is refused. A
//! premise that says the type of a constant is left out
//! where the constant is of it, as it says nothing.
//!
//! What a rule says that the grammar does not have is refused, by a
//! [`BuildError`] that names the premise or the write.

use std::collections::{BTreeMap, BTreeSet};
use std::slice;

use super::divided::Divided;
use super::error::{BuildError, Unsayable, shown};
use super::lower::DIVIDE;
use super::{
    Comparison, Constraint, Deduce, Definition, Fact, Fold, Formula, Induce, Items, Kind, Layer,
    Member, Names, Pick, Premise, RecordMember, Shape, Term, The, TypeWord, Write, Written, word,
    write,
};
use crate::Aggregator;
use crate::attribute::{self, Keyed, The as Read};
use crate::concept::descriptor::{ConceptDescriptor, ConceptFieldDescriptor};
use crate::concept::query::ConceptQuery;
use crate::constraint::Constraint as EngineConstraint;
use crate::constraint::type_of::{TypeOf, inhabits};
use crate::corpus::{Entity, Type as ValueType, Value};
use crate::formula::arguments::{Arguments, arguments};
use crate::formula::name::full_of;
use crate::notation::fold::is_fold;
use crate::pattern::Pattern;
use crate::proposition::Proposition;
use crate::proposition::shaped::{Selected, Shaped};
use crate::reduce::ReduceEntry;
use crate::rule::deductive::rename;
use crate::rule::write::{Polarity, Write as EngineWrite, Writes};
use crate::rule::{DeductiveRule, InductiveRule};
use crate::schema::Schema;
use crate::selective::{Ranking, Selective};
use crate::type_system::{Among, Primitive, Type as EngineType};
use crate::types::{Any, Typed};
use crate::{Cardinality, Parameters, Premise as EnginePremise, Term as EngineTerm};
use dialog_corpus::Relation;

type Said<T> = Result<T, Unsayable>;

/// The formula `coalesce` is, which the engine holds as a constraint.
const COALESCE: &str = "coalesce";
/// The cell a formula answers in, where it has one of the name.
const IS: &str = "is";

impl TryFrom<&DeductiveRule> for Definition {
    type Error = BuildError;

    /// The definition `rule` is, as it was written.
    fn try_from(rule: &DeductiveRule) -> Result<Self, BuildError> {
        let analysis = rule.analysis();
        let authored = analysis.authored.as_deref();
        let premises = authored.map_or(&analysis.premises, |authored| &authored.premises);
        let folds = authored.map_or(&analysis.reduce, |authored| &authored.reduce);
        let written = authored
            .and_then(|authored| authored.writes.as_deref())
            .or(rule.writes());
        let concluded;
        let (writes, folds) = match written {
            Some(writes) => (writes, [].as_slice()),
            None => {
                concluded = Writes::of_concept(rule.conclusion(), Polarity::Assert);
                (&concluded, folds.as_slice())
            }
        };
        let mut body = Body::new(premises, writes, folds)?;
        let mut when = body.members(premises)?;
        needing(rule.needs(), &when)?;
        let assert = body.writes(&mut when, &writes.assert, folds, |layer| match layer {
            // Where a conclusion that says no layer is.
            Layer::Named(layer) if layer == dialog_corpus::memory_layer() => Ok(Layer::Unsaid),
            Layer::Named(layer) if dialog_corpus::is_channel(&layer) => {
                Err(Unsayable::ChannelConclusion)
            }
            Layer::Named(layer) if !dialog_corpus::is_layer(&layer) => {
                Err(Unsayable::Layer(layer.to_string()))
            }
            layer => Ok(layer),
        })?;
        Ok(Definition::Deduce(Deduce {
            when,
            assert,
            names: Names::new(),
        }))
    }
}

impl TryFrom<&InductiveRule> for Definition {
    type Error = BuildError;

    /// The definition `rule` is, as it was written. The name an effect is
    /// found by is not part of it.
    fn try_from(rule: &InductiveRule) -> Result<Self, BuildError> {
        let analysis = rule.analysis();
        let authored = analysis.authored.as_deref();
        let premises = authored.map_or(&analysis.premises, |authored| &authored.premises);
        let writes = authored
            .and_then(|authored| authored.writes.as_deref())
            .unwrap_or(rule.writes());
        let mut body = Body::new(premises, writes, &[])?;
        body.lists = true;
        let mut when = body.members(premises)?;
        needing(rule.needs(), &when)?;
        // A write that names no layer lands where `:memory` does.
        let stored = |layer| {
            Ok(match layer {
                Layer::Unsaid => Layer::Named(dialog_corpus::memory_layer()),
                layer => layer,
            })
        };
        let assert = body.writes(&mut when, &writes.assert, &[], stored)?;
        let retract = body.writes(&mut when, &writes.retract, &[], stored)?;
        let on = rule
            .label()
            .trigger
            .iter()
            .flat_map(|trigger| trigger.relations())
            .map(|trigger| {
                trigger
                    .parse::<Relation>()
                    .map_err(|_| BuildError::Rule(Unsayable::Trigger(trigger.to_string())))
            })
            .collect::<Result<_, _>>()?;
        Ok(Definition::Induce(Induce {
            when,
            assert,
            retract,
            on,
        }))
    }
}

/// Refuses a rule that needs another to derive what no part of its form says.
/// A fold's relation is derived by the rule its name is made of and by no
/// other, so to read it is to need it.
fn needing(needs: &[String], when: &[Member]) -> Result<(), BuildError> {
    let reads = |need: &str| {
        when.iter().any(|member| {
            member.premises().iter().any(|premise| {
                matches!(premise, Premise::Fact(Fact { the: The::Relation(the), .. })
                    if the.to_string() == need)
            })
        })
    };
    let unsaid = needs
        .iter()
        .filter(|need| !(is_fold(need.as_str()) && reads(need.as_str())));
    match unsaid.cloned().collect::<Vec<_>>().as_slice() {
        [] => Ok(()),
        unsaid => Err(BuildError::Rule(Unsayable::Needs(unsaid.join(", ")))),
    }
}

/// What is known of a rule while its parts are read.
struct Body {
    /// Every variable the rule names, and each made for it here.
    taken: BTreeSet<String>,
    /// The type the facts that must hold give each of their variables, none
    /// where two of them give it another: a type said elsewhere is then said,
    /// whichever fact is written first.
    given: BTreeMap<String, Option<Kind>>,
    /// The patterns the compile took out of a premise over a concept, each by
    /// the variable it put there ([`parted`]).
    parted: BTreeMap<String, Pattern>,
    /// What holds a set that is built for a `coalesce`, each by the variable
    /// that stands for it there ([`collected`]).
    collected: BTreeMap<String, Pattern>,
    /// What stands beside the quotients for the engine alone.
    divided: Divided,
    /// The variables that stand in lists for data ([`Body::named`]).
    data: Vec<(Value, Term)>,
    /// Whether a write says the values its relation lists, as an effect's does.
    lists: bool,
    /// Whether the premise that is read is an `unless`.
    denies: bool,
}

impl Body {
    fn new(
        premises: &[EnginePremise],
        writes: &Writes,
        folds: &[ReduceEntry],
    ) -> Result<Self, BuildError> {
        let mut said = writes.variables();
        let folded = folds.iter().flat_map(|fold| {
            let by = fold.by.as_ref().and_then(EngineTerm::name);
            fold.input.name().into_iter().chain(by)
        });
        said.extend(folded.map(String::from));
        let mut taken = rename::variables(premises);
        taken.extend(said.iter().cloned());
        Ok(Body {
            taken,
            given: BTreeMap::new(),
            parted: parted(premises),
            collected: collected(premises, &said),
            divided: Divided::of(premises, &said)?,
            data: Vec::new(),
            lists: false,
            denies: false,
        })
    }

    /// A variable nothing else in the rule names.
    fn fresh(&mut self, base: &str) -> Term {
        let name = self.fresh_name(base);
        Term::Variable { name, kind: None }
    }

    /// A name nothing else in the rule has.
    fn fresh_name(&mut self, base: &str) -> String {
        let name = rename::fresh_name(base, &self.taken, &rename::Rename::new());
        self.taken.insert(name.clone());
        name
    }

    /// `:when`: each member once, in the order the premises are written.
    fn members(&mut self, premises: &[EnginePremise]) -> Result<Vec<Member>, BuildError> {
        let mut members = Vec::new();
        // The premise each member is of.
        let mut of = Vec::new();
        for (at, premise) in premises.iter().enumerate() {
            if self.divided.leaves_out(at)
                || whole(premise).is_some_and(|(name, _)| self.parted.contains_key(name))
                || building(premise).is_some_and(|(name, _)| self.collected.contains_key(name))
            {
                continue;
            }
            let refused = |why| BuildError::Premise {
                premise: premise.to_string(),
                why,
            };
            let mut read = match premise {
                EnginePremise::Assert(proposition) => self
                    .premises(proposition)
                    .map_err(refused)?
                    .into_iter()
                    .map(Member::Holds)
                    .collect(),
                EnginePremise::Unless(negation) => {
                    let mut read = Vec::new();
                    self.denies = true;
                    let denied = self.premises(&negation.0);
                    self.denies = false;
                    for premise in denied.map_err(refused)? {
                        if !read.contains(&premise) {
                            read.push(premise);
                        }
                    }
                    if read.is_empty() {
                        return Err(refused(Unsayable::Always));
                    }
                    if read.len() > 1 && !together(&read) {
                        return Err(refused(Unsayable::Together(relations(&read))));
                    }
                    vec![Member::Unless(read)]
                }
            };
            if self.divided.is_whole(at) {
                let read = read.iter_mut().flat_map(Member::premises_mut);
                read.for_each(|premise| {
                    if let Premise::Formula(quotient) = premise {
                        quotient.name = DIVIDE.to_string();
                    }
                });
            }
            members.extend(read);
            of.resize(members.len(), premise);
        }
        for member in &members {
            if let Member::Holds(Premise::Fact(fact)) = member {
                each_term(&fact.is, &mut |term| {
                    if let Term::Variable {
                        name,
                        kind: Some(kind),
                    } = term
                    {
                        let given = self.given.entry(name.clone());
                        let given = given.or_insert_with(|| Some(kind.clone()));
                        if given.as_ref() != Some(kind) {
                            *given = None;
                        }
                    }
                });
            }
        }
        let mut beside = Vec::new();
        let bound = Bound::of(&members);
        for premise in premises {
            let typed = bound.beside(premise).map_err(|why| BuildError::Premise {
                premise: premise.to_string(),
                why,
            })?;
            beside.extend(typed.into_iter().map(Premise::Typed));
        }
        for room in [true, false] {
            for (member, premise) in members.iter_mut().zip(&of) {
                let held = match member {
                    Member::Unless(_) if room => continue,
                    held => held.premises_mut(),
                };
                held.iter_mut()
                    .flat_map(shapes)
                    .try_for_each(|shape| self.lift(shape, room, &mut beside))
                    .map_err(|why| BuildError::Premise {
                        premise: premise.to_string(),
                        why,
                    })?;
            }
        }
        members.extend(self.said_beside(beside));
        let mut once: Vec<Member> = Vec::with_capacity(members.len());
        for mut member in members {
            for premise in member.premises_mut() {
                match premise {
                    Premise::Formula(formula) => {
                        self.settle(&mut formula.input);
                        self.settle(&mut formula.output);
                    }
                    Premise::Constraint(constraint) => {
                        self.settle(&mut constraint.left);
                        self.settle(&mut constraint.right);
                    }
                    Premise::Fact(_)
                    | Premise::Typed(_)
                    | Premise::Gathered(_)
                    | Premise::Collected(_)
                    | Premise::Node { .. } => {}
                }
            }
            if !once.contains(&member) {
                once.push(member);
            }
        }
        Ok(once)
    }

    /// Whether a fact gives the variable of `typed` its type.
    fn gives(&self, typed: &Term) -> bool {
        matches!(typed, Term::Variable { name, kind }
            if kind.is_some() && self.given.get(name.as_str()) == Some(kind))
    }

    /// The premises of `beside`, but the types that a fact gives.
    fn said_beside(&self, beside: Vec<Premise>) -> Vec<Member> {
        let said = beside
            .into_iter()
            .filter(|said| !matches!(said, Premise::Typed(typed) if self.gives(typed)));
        said.map(Member::Holds).collect()
    }

    /// The variable that a premise in `beside` says is `value`, one for each
    /// value, so that what is said twice is still said twice alike.
    fn named(&mut self, value: &Value, beside: &mut Vec<Premise>) -> Term {
        let known = self.data.iter().find(|(known, _)| known == value);
        let named = match known {
            Some((_, named)) => named.clone(),
            None => {
                let named = self.fresh("data");
                self.data.push((value.clone(), named.clone()));
                named
            }
        };
        let said = Premise::Constraint(Constraint {
            left: Shape::Term(named.clone()),
            is: Comparison::Equal,
            right: Shape::Term(Term::Constant(value.clone())),
        });
        if !beside.contains(&said) {
            beside.push(said);
        }
        named
    }

    /// Take the types off the parts of each list in `shape`, into `types`,
    /// each with the variable it is of. A blank gets a name for it. This is
    /// done twice: with `room` for a premise beside, of all but what may be
    /// absent, and then with none, of the rest, whose variables have to have
    /// their types already.
    fn lift(&mut self, shape: &mut Shape, room: bool, beside: &mut Vec<Premise>) -> Said<()> {
        match shape {
            Shape::Term(_) => Ok(()),
            Shape::Optional(_) if room => Ok(()),
            Shape::Optional(held) => self.lift(held, room, beside),
            Shape::Record { entries, .. } => entries
                .iter_mut()
                .try_for_each(|(_, held)| self.lift(held, room, beside)),
            Shape::Tuple(items) => items
                .first
                .iter_mut()
                .try_for_each(|held| self.lift(held, room, beside)),
            Shape::List(_) | Shape::Set(_) => self.lift_part(shape, room, beside),
            Shape::Spread(held) => untyped_in_lists(held, false),
        }
    }

    /// [`lift`](Self::lift), of a part of a list.
    fn lift_part(&mut self, part: &mut Shape, room: bool, beside: &mut Vec<Premise>) -> Said<()> {
        match part {
            // Data that holds what would read as a variable there: it stands
            // beside the list, and a variable equal to it in its place.
            Shape::Term(term @ Term::Constant(_)) => {
                if let Term::Constant(value) = &*term
                    && word::holds_mark(value)
                {
                    *term = self.named(&value.clone(), beside);
                }
                Ok(())
            }
            Shape::Term(term) => {
                let typed = term.clone();
                let (Term::Variable {
                    kind: Some(kind), ..
                }
                | Term::Blank { kind: Some(kind) }) = &typed
                else {
                    return Ok(());
                };
                let said = Premise::Typed(typed.clone());
                if !room && !self.gives(&typed) && !beside.contains(&said) {
                    return Err(Unsayable::TypeInList(write::spelled(&typed)));
                }
                *term = match untyped_term(typed.clone()) {
                    Term::Blank { .. } => self.fresh("item"),
                    term => term,
                };
                if room && let Term::Variable { name, .. } = term {
                    let typed = Premise::Typed(Term::Variable {
                        name: name.clone(),
                        kind: Some(kind.clone()),
                    });
                    if !beside.contains(&typed) {
                        beside.push(typed);
                    }
                }
                Ok(())
            }
            Shape::Optional(_) => Err(Unsayable::PartOfList("what may be absent".into())),
            Shape::Record { entries, .. } => {
                entries.iter_mut().try_for_each(|(_, held)| match held {
                    // A premise beside it would ask that it is there.
                    Shape::Optional(_) if room => Ok(()),
                    Shape::Optional(inner) => {
                        self.lift_part(inner, room, beside)?;
                        *held = may_be_missing((**inner).clone());
                        Ok(())
                    }
                    held => self.lift_part(held, room, beside),
                })
            }
            Shape::Tuple(items) | Shape::List(items) => items
                .first
                .iter_mut()
                .try_for_each(|held| self.lift_part(held, room, beside)),
            Shape::Set(parts) => parts
                .iter_mut()
                .try_for_each(|held| self.lift_part(held, room, beside)),
            // What takes several parts whole is of a type as any other is.
            Shape::Spread(held) if matches!(**held, Shape::Term(Term::Variable { .. })) => {
                self.lift_part(held, room, beside)
            }
            Shape::Spread(held) => untyped_in_lists(held, true),
        }
    }

    /// Take off each type in `shape` that a fact gives its variable.
    fn settle(&self, shape: &mut Shape) {
        each_term_mut(shape, &mut |term| {
            if let Term::Variable { name, kind } = term
                && kind.is_some()
                && self.given.get(name.as_str()) == Some(&*kind)
            {
                *kind = None;
            }
        });
    }

    fn premises(&mut self, proposition: &Proposition) -> Said<Vec<Premise>> {
        let fact = |fact| Ok(vec![Premise::Fact(fact)]);
        match proposition {
            Proposition::Concept(query) => self.concept(query),
            Proposition::Attribute(query) => {
                caused(query.cause())?;
                let (pick, among) = pick(query.cardinality(), query.ranking());
                fact(Fact {
                    layer: read_layer(query.layer())?,
                    pick,
                    among,
                    the: relation(query.the())?,
                    of: bare(query.of())?,
                    is: value(query.is())?,
                    deduced: deduced(query.deduced())?,
                })
            }
            Proposition::OptionalAttribute(query) => {
                let query = query.query();
                caused(query.cause())?;
                let (pick, among) = pick(query.cardinality(), query.ranking());
                fact(Fact {
                    layer: read_layer(query.layer())?,
                    pick,
                    among,
                    the: relation(query.the())?,
                    of: bare(query.of())?,
                    is: optional(value(query.is())?),
                    deduced: deduced(query.deduced())?,
                })
            }
            Proposition::Shaped(shaped) => match shaped.as_ref() {
                Shaped::Read(read) => {
                    caused(&read.cause)?;
                    let the = match &read.the {
                        Selected::Relation(the) => relation(the)?,
                        Selected::Collection(the) => entry(the, read.key.as_ref())?,
                    };
                    let is = read_shape(&read.is)?;
                    let (pick, among) = pick(read.cardinality, read.pick.as_ref());
                    fact(Fact {
                        layer: read_layer(&read.layer)?,
                        pick,
                        among,
                        the,
                        of: bare(&read.of)?,
                        is: match read.optional {
                            true => optional(is),
                            false => is,
                        },
                        deduced: deduced(&read.deduced)?,
                    })
                }
                Shaped::Formula(cells) => formula(
                    cells.formula().name(),
                    &cells.formula().schema(),
                    &shaped.parameters(),
                ),
            },
            Proposition::Formula(query) => {
                let mut cells = query.parameters();
                let read: Vec<_> = cells
                    .iter()
                    .filter_map(|(cell, term)| {
                        let read = self.divided.read(term.name()?)?;
                        Some((cell.clone(), read.clone()))
                    })
                    .collect();
                for (cell, read) in read {
                    cells.insert(cell, read);
                }
                formula(query.name(), &query.schema(), &cells)
            }
            Proposition::Resolver(query) => {
                let parameters = query.parameters();
                let mut output = Vec::new();
                let mut input = Vec::new();
                for (cell, _) in parameters.iter() {
                    let shape = shape(&parameters.pattern(cell).unwrap_or_else(blank))?;
                    match query.schema().get(cell) {
                        Some(field) if field.requirement().is_required() => &mut input,
                        _ => &mut output,
                    }
                    .push((Value::String(cell.clone()), untyped(shape)));
                }
                Ok(vec![Premise::Formula(Formula {
                    input: asked(query.name(), input),
                    name: full_of(query.name()),
                    output: given(output),
                })])
            }
            Proposition::Constraint(constraint) => {
                let premise = constrained(constraint, &self.collected)?;
                Ok(premise.into_iter().collect())
            }
        }
    }

    /// The facts a premise over a concept reads.
    fn concept(&mut self, query: &ConceptQuery) -> Said<Vec<Premise>> {
        let query = query.clone().conformed();
        let concept = &query.predicate;
        let bound = |name: &str| {
            query
                .terms
                .pattern(name)
                .filter(|held| !matches!(held, Pattern::Term(term) if term.is_blank()))
        };
        let read: Vec<(&str, &ConceptFieldDescriptor)> = concept
            .with()
            .iter()
            .filter(|(name, field)| {
                !field.is_optional()
                    || bound(name).is_some()
                    || bound(&Read::key_operand(name)).is_some()
            })
            .collect();
        // What the facts are of is one entity, so it needs a name where the
        // premise gives it none.
        let of = match query.terms.get("this") {
            Some(this) if !this.is_blank() => bare(this)?,
            _ if read.len() == 1 && read[0].1.conforms().is_none() => Term::Blank { kind: None },
            _ => self.fresh("this"),
        };
        // The variables of the slots nothing binds: the fields that read in one
        // slot read in one layer.
        let mut unbound: BTreeMap<&str, String> = BTreeMap::new();
        let mut facts = Vec::new();
        for (name, field) in read {
            let mut is = match query.terms.pattern(name) {
                Some(Pattern::Term(EngineTerm::Variable {
                    name: Some(whole), ..
                })) if self.parted.contains_key(whole.as_ref() as &str) => {
                    read_shape(&self.parted[whole.as_ref() as &str])?
                }
                Some(held) => read_shape(&held)?,
                None => Shape::Term(Term::Blank { kind: None }),
            };
            if let Shape::Optional(_) = is
                && !field.is_optional()
            {
                return Err(Unsayable::MayBeAbsent(name.to_string()));
            }
            if let Some(target) = field.conforms() {
                let of = match &is {
                    Shape::Term(Term::Blank { .. }) => {
                        let named = self.fresh(name);
                        is = Shape::Term(named.clone());
                        named
                    }
                    Shape::Term(term) => untyped_term(term.clone()),
                    _ => return Err(Unsayable::ShapedEntity(name.to_string())),
                };
                self.conforming(&of, target, &mut facts)?;
            }
            match typed_as(&mut is, field.content_type())? {
                None => {}
                Some(other @ Term::Variable { .. }) => facts.push(Premise::Typed(other)),
                Some(_) => return Err(Unsayable::TwoTypes(name.to_string())),
            }
            let key = query.terms.get(&Read::key_operand(name));
            let (pick, among) = pick(field.cardinality(), field.ranking().as_ref());
            facts.push(Premise::Fact(Fact {
                layer: match field.descriptor().layer() {
                    None => Layer::Unsaid,
                    Some(EngineTerm::Variable {
                        name: Some(slot), ..
                    }) => match query.terms.get(slot) {
                        // A slot named like a field, or `this`, holds what the
                        // premise reads there, and binds no layer.
                        Some(held) if !held.is_blank() && !names_field(&query.predicate, slot) => {
                            entity_layer(held)?
                        }
                        // Bound to nothing, it still reads the facts of each
                        // layer, which `_` does not say: `_` reads what rules
                        // conclude too. An `unless` binds nothing, so there it
                        // has no way to be said.
                        _ if self.denies => return Err(Unsayable::UnboundLayer),
                        _ => Layer::Variable(
                            unbound
                                .entry(slot)
                                .or_insert_with(|| self.fresh_name(slot))
                                .clone(),
                        ),
                    },
                    Some(layer) => read_layer(layer)?,
                },
                pick,
                among,
                the: entry(field.the(), key)?,
                of: of.clone(),
                is: match field.is_optional() {
                    true => optional(is),
                    false => is,
                },
                deduced: None,
            }));
        }
        Ok(facts)
    }

    /// The facts that make `of` one of `concept`, its optional fields left
    /// out: they are there or not.
    fn conforming(
        &mut self,
        of: &Term,
        concept: &ConceptDescriptor,
        facts: &mut Vec<Premise>,
    ) -> Said<()> {
        let mut terms = Parameters::new();
        terms.insert(
            "this".to_string(),
            match of {
                Term::Variable { name, .. } => EngineTerm::var(name.as_str()),
                Term::Blank { .. } => EngineTerm::blank(),
                Term::Constant(value) | Term::Number { value, .. } => {
                    EngineTerm::Constant(value.clone())
                }
            },
        );
        facts.extend(self.concept(&ConceptQuery {
            predicate: concept.clone(),
            terms,
        })?);
        Ok(())
    }

    /// The writes, each once. The types their lists say of a part are put in
    /// `when`.
    fn writes(
        &mut self,
        when: &mut Vec<Member>,
        writes: &[EngineWrite],
        folds: &[ReduceEntry],
        layered: impl Fn(Layer) -> Said<Layer>,
    ) -> Result<Vec<Write>, BuildError> {
        let mut once: Vec<Write> = Vec::with_capacity(writes.len());
        for write in writes {
            let fold = folds.iter().find(
                |fold| matches!(&write.is, Pattern::Term(is) if is.name() == Some(&fold.field)),
            );
            let mut types = Vec::new();
            let write = self
                .write(write, fold)
                .and_then(|mut written| {
                    if let Written::Each(is) = &mut written.is {
                        self.lift(is, true, &mut types)?;
                        self.lift(is, false, &mut types)?;
                    }
                    Ok(Write {
                        layer: layered(written.layer)?,
                        ..written
                    })
                })
                .map_err(|why| BuildError::Write {
                    the: write.the().to_string(),
                    why,
                })?;
            for typed in self.said_beside(types) {
                if !when.contains(&typed) {
                    when.push(typed);
                }
            }
            if !once.contains(&write) {
                once.push(write);
            }
        }
        Ok(once)
    }

    fn write(&self, write: &EngineWrite, reduced: Option<&ReduceEntry>) -> Said<Write> {
        let is = match (&write.fold, reduced) {
            (Some(fold), _) => {
                let Pattern::Term(of) = &write.is else {
                    return Err(Unsayable::Fold(fold.apply.to_string()));
                };
                Written::Fold(self.fold(fold.apply, of, fold.by.as_ref(), fold.fits.as_ref())?)
            }
            (None, Some(entry)) => {
                let (by, fits) = (entry.by.as_ref(), entry.fits.as_ref());
                Written::Fold(self.fold(entry.aggregator, &entry.input, by, fits)?)
            }
            (None, None) => {
                let mut is = shape(&write.is)?;
                if !write.retracts_cell() {
                    // A write is of the type of its relation, whatever the
                    // variable carries: its value is one the body gives.
                    if let Shape::Term(Term::Variable { kind, .. }) = &mut is {
                        *kind = None;
                    }
                    typed_as(&mut is, write.attribute.content_type())?;
                }
                // Said even where a fact gives the variable that type: rules
                // conclude a relation under a type, a command is known by it,
                // and what an effect stores goes through it.
                if !matches!(is, Shape::Term(_)) {
                    self.settle(&mut is);
                }
                Written::Each(match write.optional {
                    true => optional(is),
                    false => is,
                })
            }
        };
        Ok(Write {
            layer: match write.layer() {
                None => Layer::Unsaid,
                Some(layer) => read_layer(layer)?,
            },
            pick: match &is {
                // What the engine writes as many, said as an author does.
                Written::Fold(Fold::Distinct(_)) => Pick::One,
                _ => pick(write.attribute.cardinality(), None).0,
            },
            the: entry(write.the(), write.key.as_ref())?,
            of: bare(&write.of)?,
            is,
            among: match self.lists {
                true => write.attribute.among().to_vec(),
                false => Vec::new(),
            },
        })
    }

    fn fold(
        &self,
        with: Aggregator,
        of: &EngineTerm<Any>,
        by: Option<&EngineTerm<Any>>,
        fits: Option<&Pattern>,
    ) -> Said<Fold> {
        let refused = || Unsayable::Fold(with.to_string());
        let named = |term| match bare(term)? {
            term @ Term::Variable { .. } => Ok(term),
            _ => Err(refused()),
        };
        let of = named(of)?;
        Ok(match (with, by) {
            (Aggregator::Count, _) => Fold::Count(of),
            (Aggregator::Distinct, _) => Fold::Distinct(of),
            (Aggregator::List, Some(by)) => Fold::List { of, by: named(by)? },
            (Aggregator::Max | Aggregator::Min, by) => Fold::Pick {
                greatest: with == Aggregator::Max,
                of,
                by: by.map(named).transpose()?,
                fits: fits.map(shape).transpose()?,
            },
            _ => return Err(refused()),
        })
    }
}

/// The variable and the pattern of an equality the compile wrote: it reads a
/// premise over a concept that holds a pattern as one holding a variable, and
/// sets that equal to the pattern beside it. The variable is named by the
/// pattern, and numbered where the pattern holds a blank.
fn whole(premise: &EnginePremise) -> Option<(&str, &Pattern)> {
    let EnginePremise::Assert(Proposition::Constraint(EngineConstraint::Equality(held))) = premise
    else {
        return None;
    };
    let name = held.this.as_term()?.name()?;
    let written = held.is.is_composite().then(|| held.is.to_string())?;
    let rest = name.strip_prefix(&written)?;
    (rest.is_empty() || rest.starts_with('#')).then_some((name, &held.is))
}

/// The variable that `premise` sets equal to what holds a set that is built,
/// and that.
fn building(premise: &EnginePremise) -> Option<(&str, &Pattern)> {
    let EnginePremise::Assert(Proposition::Constraint(EngineConstraint::Equality(held))) = premise
    else {
        return None;
    };
    let name = held.this.as_term()?.name()?;
    builds(&held.is).then_some((name, &held.is))
}

/// What the `coalesce`s of `premises` take that holds a set that is built: the
/// engine's cells hold a term, so it is an equality beside them there, which no
/// premise says. A variable that stands anywhere else, `said` in a write among
/// them, is not one of these.
fn collected(premises: &[EnginePremise], said: &BTreeSet<String>) -> BTreeMap<String, Pattern> {
    let mut found: BTreeMap<String, Pattern> = BTreeMap::new();
    let mut again = said.clone();
    for (name, pattern) in premises.iter().filter_map(building) {
        if found.insert(name.into(), pattern.clone()).is_some() {
            again.insert(name.into());
        }
        again.extend(pattern.variables().into_iter().map(String::from));
    }
    if found.is_empty() {
        return found;
    }
    for premise in premises.iter().filter(|held| building(held).is_none()) {
        match premise {
            EnginePremise::Assert(Proposition::Constraint(EngineConstraint::Coalesce(held))) => {
                again.extend(held.is.name().map(String::from));
            }
            other => again.extend(rename::variables(slice::from_ref(other))),
        }
    }
    found.retain(|name, _| !again.contains(name));
    found
}

/// The patterns taken out of the premises over a concept among `premises`.
fn parted(premises: &[EnginePremise]) -> BTreeMap<String, Pattern> {
    let read: BTreeSet<&str> = premises
        .iter()
        .filter_map(|premise| match premise {
            EnginePremise::Assert(Proposition::Concept(query)) => Some(query.terms.iter()),
            _ => None,
        })
        .flatten()
        .filter_map(|(_, term)| term.name())
        .collect();
    premises
        .iter()
        .filter_map(whole)
        .filter(|(name, _)| read.contains(name))
        .map(|(name, pattern)| (name.to_string(), pattern.clone()))
        .collect()
}

/// The relations `premises` read, for a message.
/// Whether `(unless #{…})` holds `premises`: facts of one entity, each of which
/// has a value where it holds.
fn together(premises: &[Premise]) -> bool {
    let mut of = None;
    premises.iter().all(|premise| match premise {
        Premise::Fact(fact) => {
            *of.get_or_insert(&fact.of) == &fact.of
                && !matches!(fact.is, Shape::Optional(_))
                && fact.deduced.is_none()
        }
        _ => false,
    })
}

fn relations(premises: &[Premise]) -> Vec<String> {
    let read = premises.iter().filter_map(|premise| match premise {
        Premise::Fact(fact) => Some(match &fact.the {
            The::Relation(the) => the.to_string(),
            The::Entry { domain, .. } => format!("{domain}/*"),
        }),
        _ => None,
    });
    read.collect::<BTreeSet<_>>().into_iter().collect()
}

fn blank() -> Pattern {
    Pattern::Term(EngineTerm::blank())
}

fn record(entries: Vec<(Value, Shape)>) -> Shape {
    Shape::Record {
        entries,
        each: None,
        rest: None,
    }
}

/// What the formula `name` is asked with, given by its cells: its one input as
/// it is, or several as they are written ([`arguments`]).
fn asked(name: &str, mut input: Vec<(Value, Shape)>) -> Shape {
    if let Some(written) = arguments(name) {
        let place = |cell: &Value| {
            let mut cells = written.cells().into_iter();
            cells.position(|held| matches!(cell, Value::String(cell) if cell == held))
        };
        input.sort_by_key(|(cell, _)| place(cell));
        if let Arguments::Listed(_) = written {
            return Shape::Tuple(Items {
                first: input.into_iter().map(|(_, held)| held).collect(),
                rest: None,
            });
        }
        for (cell, _) in &mut input {
            if let Value::String(held) = cell
                && let Some(name) = written.name(held)
            {
                *held = name.into();
            }
        }
    }
    match input.len() {
        1 => input.remove(0).1,
        _ => record(input),
    }
}

fn optional(shape: Shape) -> Shape {
    match shape {
        Shape::Optional(_) => shape,
        shape => Shape::Optional(Box::new(shape)),
    }
}

/// The shapes `premise` holds.
fn shapes(premise: &mut Premise) -> Vec<&mut Shape> {
    match premise {
        Premise::Fact(fact) => vec![&mut fact.is],
        Premise::Formula(formula) => vec![&mut formula.input, &mut formula.output],
        Premise::Constraint(constraint) => vec![&mut constraint.left, &mut constraint.right],
        Premise::Typed(_) | Premise::Gathered(_) | Premise::Collected(_) | Premise::Node { .. } => {
            Vec::new()
        }
    }
}

/// What a part of a form that may be left out is, under a key in a list.
fn may_be_missing(held: Shape) -> Shape {
    match word::symbol(word::OPTION) {
        Some(option) => Shape::List(Items {
            first: vec![Shape::Term(Term::Constant(option)), held],
            rest: None,
        }),
        None => optional(held),
    }
}

/// The terms of `shape` that give a variable its type.
fn each_term<'a>(shape: &'a Shape, see: &mut impl FnMut(&'a Term)) {
    match shape {
        Shape::Term(term) => see(term),
        Shape::Record {
            entries,
            each,
            rest,
        } => {
            for (_, held) in entries {
                each_term(held, see);
            }
            if let Some((key, held)) = each.as_deref() {
                see(key);
                each_term(held, see);
            }
            if let Some(rest) = rest {
                each_term(rest, see);
            }
        }
        Shape::Tuple(items) => {
            for item in &items.first {
                each_term(item, see);
            }
            items.rest.iter().for_each(see);
        }
        // A type in a list is said beside it ([`Body::lift`]).
        Shape::List(_) => {}
        // A set has no parts a variable takes one value from.
        Shape::Set(_) | Shape::Spread(_) => {}
        // Absent where there is no value, so it gives its variable no type.
        Shape::Optional(_) => {}
    }
}

fn each_term_mut(shape: &mut Shape, change: &mut impl FnMut(&mut Term)) {
    match shape {
        Shape::Term(term) => change(term),
        Shape::Record {
            entries,
            each,
            rest,
        } => {
            for (_, held) in entries {
                each_term_mut(held, change);
            }
            if let Some((key, held)) = each.as_deref_mut() {
                change(key);
                each_term_mut(held, change);
            }
            if let Some(rest) = rest {
                each_term_mut(rest, change);
            }
        }
        Shape::Tuple(items) | Shape::List(items) => {
            for item in &mut items.first {
                each_term_mut(item, change);
            }
            items.rest.iter_mut().for_each(change);
        }
        Shape::Set(parts) => parts
            .iter_mut()
            .for_each(|part| each_term_mut(part, change)),
        Shape::Spread(held) | Shape::Optional(held) => each_term_mut(held, change),
    }
}

fn untyped_term(term: Term) -> Term {
    match term {
        Term::Variable { name, .. } => Term::Variable { name, kind: None },
        Term::Blank { .. } => Term::Blank { kind: None },
        constant => constant,
    }
}

fn untyped(mut shape: Shape) -> Shape {
    each_term_mut(&mut shape, &mut |term| {
        if let Term::Variable { kind, .. } | Term::Blank { kind } = term {
            *kind = None;
        }
    });
    shape
}

/// What `kind` says of a term, where it says something, and whether it admits
/// absence.
fn said(kind: Option<&EngineType>) -> Said<(Option<Kind>, bool)> {
    let Some(kind) = kind else {
        return Ok((None, false));
    };
    let absent = kind.is_optional();
    let unsaid = || Unsayable::Type(kind.to_string());
    let held = kind.clone().required();
    if held == EngineType::from(Primitive::ALL).required() {
        return Ok((None, absent));
    }
    let Some(refined) = held.refinement() else {
        let numbers = held == EngineType::from(ValueType::Number);
        let one = match numbers {
            true => Some(ValueType::Number),
            false => held.primitive_part().as_singleton(),
        };
        let word = one.and_then(TypeWord::new).ok_or_else(unsaid)?;
        return Ok((Some(Kind::Type(word)), absent));
    };
    match refined.among.as_deref() {
        Some(Among::Entities(cases)) => return Ok((Some(Kind::Cases(cases.clone())), absent)),
        Some(Among::Shapes(shapes)) => {
            // A shape that states no record is a plan's own: no term is
            // written with one.
            let mut shapes = shapes.iter();
            let (Some(record), None) = (shapes.next(), shapes.next()) else {
                return Err(unsaid());
            };
            if record.stated().is_empty() {
                return Err(unsaid());
            }
            let members = record.stated().iter().map(|(key, held)| {
                let (kind, optional) = said(Some(held))?;
                Ok(RecordMember {
                    key: key.clone(),
                    kind,
                    optional,
                })
            });
            let members = members.collect::<Said<Vec<_>>>()?;
            return Ok((Some(Kind::Record(members)), absent));
        }
        None => {}
    }
    // A sized number type is every number, seen through it.
    let mut views = refined.views.iter();
    let word = views
        .next()
        .filter(|view| held == EngineType::from(*view))
        .and_then(TypeWord::new)
        .ok_or_else(unsaid)?;
    Ok((Some(Kind::Type(word)), absent))
}

/// A term as a value stands: typed where it says a type, and an option where
/// it may be absent.
fn value<T: Typed>(term: &EngineTerm<T>) -> Said<Shape> {
    let (held, absent) = match term {
        EngineTerm::Constant(value) => (Term::Constant(value.clone()), false),
        EngineTerm::Variable { name, .. } => {
            let (kind, absent) = said(term.kind().as_ref())?;
            let held = match name {
                Some(name) => Term::Variable {
                    name: name.to_string(),
                    kind,
                },
                None => Term::Blank { kind },
            };
            (held, absent)
        }
    };
    Ok(match absent {
        true => optional(Shape::Term(held)),
        false => Shape::Term(held),
    })
}

/// What a `coalesce` gives, with the type it is read through: a row it gives a
/// value of another type is no match, so two rules that say another type here
/// answer differently.
fn given_as(is: &EngineTerm<Any>) -> Said<Shape> {
    Ok(match value(is)? {
        // It always gives a value.
        Shape::Optional(held) => *held,
        held => held,
    })
}

/// What the premises of a rule that must hold bind.
struct Bound {
    /// The variables that have a value in every match.
    always: BTreeSet<String>,
    /// The terms read as what may be missing.
    missing: Vec<Term>,
}

impl Bound {
    fn of(members: &[Member]) -> Self {
        let mut always = BTreeSet::new();
        let mut missing = Vec::new();
        let mut see = |term: &Term| {
            if let Term::Variable { name, .. } = term {
                always.insert(name.clone());
            }
        };
        for member in members {
            match member {
                Member::Holds(Premise::Fact(fact)) => {
                    see(&fact.of);
                    each_term(&fact.is, &mut see);
                    if let Shape::Optional(held) = &fact.is
                        && let Shape::Term(term) = &**held
                    {
                        missing.push(term.clone());
                    }
                }
                Member::Holds(Premise::Formula(formula)) => {
                    each_term(&formula.output, &mut see);
                    if formula.name != full_of(COALESCE) {
                        each_term(&formula.input, &mut see);
                    }
                }
                _ => {}
            }
        }
        Bound { always, missing }
    }

    /// The types that the cells of a `coalesce` say what it takes is of, as
    /// premises that stand beside it: a row where one is of another type is no
    /// match, whichever of them it takes. None under `unless`, where such a row
    /// answers alike either way.
    ///
    /// The type of what may be missing says nothing of the source, which is then
    /// passed over. Of the fallback it leaves out rows that no premise does, so
    /// that rule has no definition.
    fn beside(&self, premise: &EnginePremise) -> Said<Vec<Term>> {
        let EnginePremise::Assert(Proposition::Constraint(EngineConstraint::Coalesce(held))) =
            premise
        else {
            return Ok(Vec::new());
        };
        let typed = |cell: &EngineTerm<Any>| {
            Ok(match given_as(cell)? {
                Shape::Term(typed @ Term::Variable { kind: Some(_), .. }) => Some(typed),
                _ => None,
            })
        };
        let demanded = |cell: &EngineTerm<Any>| {
            cell.kind().is_none_or(|kind| !kind.is_optional())
                || cell.name().is_some_and(|name| self.always.contains(name))
        };
        let mut said = Vec::new();
        if let Some(fallback) = typed(&held.fallback)? {
            match demanded(&held.fallback) {
                true => said.push(fallback),
                false if self.missing.contains(&fallback) => {}
                false => {
                    let name = held.fallback.name().unwrap_or_default();
                    return Err(Unsayable::TypeOfMissing(name.into()));
                }
            }
        }
        // A fallback that must have a value gives its variable one.
        let source = held.source.name();
        let given = source.is_some_and(|name| self.always.contains(name))
            || (source == held.fallback.name() && demanded(&held.fallback));
        if given && let Some(source) = typed(&held.source)? {
            said.push(source);
        }
        Ok(said)
    }
}

/// A term where its place says its type: an entity, a key, a layer.
fn bare<T: Typed>(term: &EngineTerm<T>) -> Said<Term> {
    Ok(match term {
        EngineTerm::Constant(value) => Term::Constant(value.clone()),
        EngineTerm::Variable { name: None, .. } => Term::Blank { kind: None },
        EngineTerm::Variable {
            name: Some(name), ..
        } => Term::Variable {
            name: name.to_string(),
            kind: None,
        },
    })
}

/// Whether no variable in a list or a set in `shape`, which stands after `...`,
/// says a type. It is of a part of each of several items, and the variable is
/// all of those, so a premise beside it would say another thing.
fn untyped_in_lists(shape: &Shape, inside: bool) -> Said<()> {
    match shape {
        Shape::Term(
            typed @ (Term::Variable { kind: Some(_), .. } | Term::Blank { kind: Some(_) }),
        ) if inside => Err(Unsayable::TypeInList(write::spelled(typed))),
        Shape::Term(Term::Constant(value)) if inside && word::holds_mark(value) => {
            Err(Unsayable::PartOfList(shown(value)))
        }
        Shape::Term(_) => Ok(()),
        Shape::Optional(_) if inside => Err(Unsayable::PartOfList("what may be absent".into())),
        Shape::Optional(held) | Shape::Spread(held) => untyped_in_lists(held, inside),
        Shape::Record { entries, .. } => entries
            .iter()
            .try_for_each(|(_, held)| untyped_in_lists(held, inside)),
        Shape::Tuple(items) => {
            let mut held = items.first.iter();
            held.try_for_each(|held| untyped_in_lists(held, inside))
        }
        Shape::List(items) => {
            let mut held = items.first.iter();
            held.try_for_each(|held| untyped_in_lists(held, true))
        }
        Shape::Set(parts) => parts
            .iter()
            .try_for_each(|held| untyped_in_lists(held, true)),
    }
}

/// Whether `pattern` is or holds a set that is built.
fn builds(pattern: &Pattern) -> bool {
    match pattern {
        Pattern::Term(_) => false,
        Pattern::Map(map) => map.entries().iter().any(|(_, held)| builds(held)),
        Pattern::List(list) => {
            let held = list.items().iter().chain(list.each()).chain(list.after());
            held.into_iter().any(builds)
        }
        Pattern::Set(set) => {
            set.is_built() || set.parts().iter().any(|part| builds(part.pattern()))
        }
    }
}

/// `shape` of a premise, where a set is one that is read. One that is built
/// there parts nothing, which no premise says.
fn read_shape(pattern: &Pattern) -> Said<Shape> {
    match builds(pattern) {
        true => Err(Unsayable::Pattern(pattern.to_string())),
        false => shape(pattern),
    }
}

fn shape(pattern: &Pattern) -> Said<Shape> {
    let rest = |rest: Option<&EngineTerm<Any>>| rest.map(bare).transpose();
    Ok(match pattern {
        Pattern::Term(term) => value(term)?,
        Pattern::Map(map) => Shape::Record {
            entries: map
                .entries()
                .iter()
                .map(|(key, held)| Ok((key.clone(), shape(held)?)))
                .collect::<Said<_>>()?,
            each: None,
            rest: rest(map.rest())?.map(|rest| Box::new(Shape::Term(rest))),
        },
        Pattern::Set(set) => {
            let parts = set.parts().iter().map(|part| {
                let held = shape(part.pattern())?;
                Ok(match part.is_run() {
                    true => Shape::Spread(Box::new(held)),
                    false => held,
                })
            });
            Shape::Set(parts.collect::<Said<_>>()?)
        }
        Pattern::List(list) => {
            let mut first: Vec<_> = list.items().iter().map(shape).collect::<Said<_>>()?;
            // What each of the items after the first is, or what takes them
            // where more stand after it, is a part among the others.
            let run = match (list.each(), list.run()) {
                (Some(each), _) => Some(shape(each)?),
                (None, Some(run)) if !list.after().is_empty() => Some(Shape::Term(bare(run)?)),
                (None, _) => None,
            };
            let spreads = run.is_some();
            first.extend(run.map(|run| Shape::Spread(Box::new(run))));
            for held in list.after() {
                first.push(shape(held)?);
            }
            let items = Items {
                first,
                rest: match spreads {
                    true => None,
                    false => rest(list.run())?,
                },
            };
            match list.is_tuple() {
                true => Shape::Tuple(items),
                false => Shape::List(items),
            }
        }
    })
}

/// Say `declared`, the type of the relation, of a term. A read sees the value
/// through it, so it stands there in place of the type the term carries, which
/// is given back where it says something else. A number takes it as a variable
/// does. A constant the type does not have is refused: a read of the relation
/// finds none, and with the type left unsaid the form would find it.
fn typed_as(shape: &mut Shape, declared: Option<ValueType>) -> Said<Option<Term>> {
    let term = match shape {
        Shape::Term(term) => term,
        Shape::Optional(held) => return typed_as(held, declared),
        _ => return Ok(None),
    };
    let Some(declared) = declared else {
        return Ok(None);
    };
    if let Term::Constant(value) = term {
        // A number written out is read among the numbers of every type.
        if declared == ValueType::Number && word::is_number(value) {
            return Ok(None);
        }
        if !(word::is_number(value) && declared.is_number()) {
            // A text that names an entity is one where an entity is read. A map
            // or a list is of its type by itself, which has no word.
            return match inhabits(&declared.into(), &value.clone().conform(declared)) {
                true => Ok(None),
                false => Err(Unsayable::NotOfType(
                    shown(value),
                    type_word(declared)?.to_string(),
                )),
            };
        }
        let kind = type_word(declared)?;
        if kind.held(value).is_none() {
            return Err(Unsayable::NotOfType(shown(value), kind.to_string()));
        }
        *term = Term::Number {
            kind,
            value: value.clone(),
        };
        return Ok(None);
    }
    let other = term.clone();
    let (Term::Variable { kind, .. } | Term::Blank { kind }) = term else {
        return Ok(None);
    };
    let carried = kind.replace(Kind::Type(type_word(declared)?));
    Ok(match &carried {
        None => None,
        // `natural32` is a natural, as `natural` says.
        Some(Kind::Type(carried)) if same_values(carried.value_type(), declared) => None,
        // Cases and a record narrow what a type admits, so they are what the
        // read says.
        Some(Kind::Cases(_) | Kind::Record(_)) => {
            *kind = carried;
            None
        }
        Some(Kind::Type(_)) => Some(other),
    })
}

fn type_word(kind: ValueType) -> Said<TypeWord> {
    TypeWord::new(kind).ok_or_else(|| Unsayable::Type(kind.to_string()))
}

/// Whether what is read as `declared` is of the type `carried`.
fn same_values(carried: ValueType, declared: ValueType) -> bool {
    carried == declared
        || (!carried.is_view() && Primitive::singleton(carried) == Primitive::singleton(declared))
}

fn caused(cause: &EngineTerm<Vec<u8>>) -> Said<()> {
    match cause.is_blank() {
        true => Ok(()),
        false => Err(Unsayable::Cause),
    }
}

fn deduced(term: &EngineTerm<bool>) -> Said<Option<Term>> {
    match term.is_blank() {
        true => Ok(None),
        false => bare(term).map(Some),
    }
}

/// Whether `slot` is the parameter of a field of `concept`, or `this`.
fn names_field(concept: &ConceptDescriptor, slot: &str) -> bool {
    slot == "this" || concept.with().iter().any(|(name, _)| name == slot)
}

fn read_layer(term: &EngineTerm<Entity>) -> Said<Layer> {
    match term.is_blank() {
        // A blank reads every layer, as `_` does.
        true => Ok(Layer::Unsaid),
        false => entity_layer(term),
    }
}

fn entity_layer<T: Typed>(term: &EngineTerm<T>) -> Said<Layer> {
    match term {
        EngineTerm::Constant(Value::Entity(layer)) => Ok(Layer::Named(layer.clone())),
        EngineTerm::Constant(other) => Err(Unsayable::Layer(shown(other))),
        EngineTerm::Variable {
            name: Some(name), ..
        } => Ok(Layer::Variable(name.to_string())),
        EngineTerm::Variable { name: None, .. } => Err(Unsayable::UnboundLayer),
    }
}

/// How a read elects, and the values it ranks by where its attribute lists
/// them. `last` is the claim a read of one takes, whether the relation keeps one
/// or many, and `top` ranks a listing as `min` does.
fn pick(cardinality: Cardinality, ranking: Option<&Ranking>) -> (Pick, Vec<Value>) {
    let Some(ranking) = ranking else {
        return match cardinality {
            Cardinality::One => (Pick::One, Vec::new()),
            Cardinality::Many => (Pick::Many, Vec::new()),
        };
    };
    match ranking.aggregate {
        // A `top` of no listing elects as `last` does.
        Selective::Top if ranking.listed.is_empty() => (Pick::One, Vec::new()),
        Selective::Last => (Pick::One, Vec::new()),
        Selective::Max => (Pick::Max, ranking.listed.clone()),
        Selective::Min | Selective::Top => (Pick::Min, ranking.listed.clone()),
    }
}

fn relation(the: &EngineTerm<attribute::Relation>) -> Said<The> {
    match the {
        EngineTerm::Constant(Value::Symbol(the)) => Ok(The::Relation(the.clone())),
        EngineTerm::Constant(other) => Err(Unsayable::Relation(shown(other))),
        EngineTerm::Variable { .. } => Err(Unsayable::VariableRelation),
    }
}

/// The relation `the` names, or the entry of its collection under `key`.
fn entry(the: &Read, key: Option<&EngineTerm<Any>>) -> Said<The> {
    Ok(match the {
        Read::Relation(the) => The::Relation(the.clone().into()),
        Read::Collection { domain, keyed } => The::Entry {
            domain: domain.clone(),
            name: match key {
                Some(key) => bare(key)?,
                None => Term::Blank { kind: None },
            },
            position: *keyed == Keyed::Sequence,
        },
    })
}

/// What a formula or a resolver gives, by its cells. A cell left blank says
/// nothing, and is left out.
fn given(mut cells: Vec<(Value, Shape)>) -> Shape {
    cells.retain(|(_, held)| !matches!(held, Shape::Term(Term::Blank { .. })));
    record(cells)
}

/// Whether `kind`, the type of a term in a cell of a formula, says no more
/// than `given`, the type the formula gives the cell. A difference is given a
/// result of any number and makes one that may be negative.
fn says_nothing(kind: Option<EngineType>, given: Option<&EngineType>) -> bool {
    match (&kind, given) {
        (Some(EngineType::Primitive(kind)), Some(EngineType::Primitive(given))) => {
            kind.union(*given) == *kind
        }
        _ => kind.as_ref() == given,
    }
}

/// `(input name output)`: a formula of one input takes it bare, and one that
/// answers in `is` gives it bare. Such a one is given every other cell, those
/// it can do without too, as the `places` a decimal is rounded to.
fn formula(name: &str, schema: &Schema, parameters: &Parameters) -> Said<Vec<Premise>> {
    let mut cells: Vec<_> = schema.iter().collect();
    cells.sort_by_key(|(cell, _)| *cell);
    let answers_is = schema.contains(IS);
    let mut input = Vec::new();
    let mut output = Vec::new();
    for (cell, field) in cells {
        let held = parameters.pattern(cell).unwrap_or_else(blank);
        let held = match &held {
            // The type the formula gives the cell, or one that has every value
            // of it: neither says anything of it.
            Pattern::Term(term) if says_nothing(term.kind(), field.content_type()) => {
                Shape::Term(bare(term)?)
            }
            held => read_shape(held)?,
        };
        let required = field.requirement().is_required();
        let is_given = match answers_is {
            true => cell != IS,
            false => required,
        };
        if is_given && !required && matches!(held, Shape::Term(Term::Blank { .. })) {
            continue;
        }
        match is_given {
            true => &mut input,
            false => &mut output,
        }
        .push((Value::String(cell.clone()), held));
    }
    Ok(vec![Premise::Formula(Formula {
        input: asked(name, input),
        name: full_of(name),
        output: match answers_is {
            true => output.remove(0).1,
            false => given(output),
        },
    })])
}

/// The premise that says a type of a term, or none where it is a constant of
/// that type.
fn type_said(said_of: &TypeOf) -> Said<Option<Premise>> {
    if let EngineTerm::Constant(value) = &said_of.of {
        return match inhabits(&said_of.is, value) {
            true => Ok(None),
            false => Err(Unsayable::NotOfType(shown(value), said_of.is.to_string())),
        };
    }
    let (Some(kind), false) = said(Some(&said_of.is))? else {
        return Err(Unsayable::Type(said_of.is.to_string()));
    };
    let mut typed = bare(&said_of.of)?;
    if let Term::Variable { kind: held, .. } | Term::Blank { kind: held } = &mut typed {
        *held = Some(kind);
    }
    Ok(Some(Premise::Typed(typed)))
}

/// The premise `constraint` is, or none where it says nothing ([`type_said`]).
/// What stands for a variable of `collected` in a `coalesce` is said there.
fn constrained(
    constraint: &EngineConstraint,
    collected: &BTreeMap<String, Pattern>,
) -> Said<Option<Premise>> {
    let compared = |left: Shape, is: Comparison, right: Shape| {
        Ok(Some(Premise::Constraint(Constraint { left, is, right })))
    };
    match constraint {
        EngineConstraint::Partition(_) => Err(Unsayable::Pattern(constraint.to_string())),
        EngineConstraint::Equality(held) => compared(
            read_shape(&held.this)?,
            Comparison::Equal,
            read_shape(&held.is)?,
        ),
        EngineConstraint::LessThan(held) => {
            compared(value(&held.of)?, Comparison::Less, value(&held.with)?)
        }
        EngineConstraint::AtMost(held) => compared(
            value(&held.of)?,
            Comparison::LessOrEqual,
            value(&held.with)?,
        ),
        EngineConstraint::GreaterThan(held) => {
            compared(value(&held.of)?, Comparison::Greater, value(&held.with)?)
        }
        EngineConstraint::AtLeast(held) => compared(
            value(&held.of)?,
            Comparison::GreaterOrEqual,
            value(&held.with)?,
        ),
        EngineConstraint::StartsWith(held) => {
            let prefix = value(&held.prefix)?;
            if let Shape::Term(Term::Constant(value)) = &prefix
                && !matches!(value, Value::String(_))
            {
                let text = type_word(ValueType::String)?;
                return Err(Unsayable::NotOfType(shown(value), text.to_string()));
            }
            compared(value(&held.of)?, Comparison::StartsWith, prefix)
        }
        EngineConstraint::Coalesce(held) => {
            let cell = |name: &str, term: &EngineTerm<Any>| {
                let built = term.name().and_then(|name| collected.get(name));
                let held = match built {
                    Some(pattern) => shape(pattern)?,
                    None => Shape::Term(bare(term)?),
                };
                Ok((Value::String(name.to_string()), held))
            };
            Ok(Some(Premise::Formula(Formula {
                input: asked(
                    COALESCE,
                    vec![
                        cell("source", &held.source)?,
                        cell("fallback", &held.fallback)?,
                    ],
                ),
                name: full_of(COALESCE),
                output: given_as(&held.is)?,
            })))
        }
        EngineConstraint::TypeOf(held) => type_said(held),
    }
}
