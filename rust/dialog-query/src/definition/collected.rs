//! The steps a rule with a gather runs in.
//!
//! A rule is one record, and a gather in it says a query of its own
//! ([`Collected`]). The engine folds what a rule concludes, one relation a
//! subject, so what a gather gives is worked out by a rule of its own, a step,
//! and read by the rule around it:
//!
//! ```clj
//! (deduce {:when #{(?0 :list/name ?1)
//!                  ({:of ?2 :per [?0] :order [?2] :when #{(?0 :list/item ?2)}} list ?3)}
//!          :assert #{(?0 :app/page {:name ?1 :items [... ?3]})}})
//!
//! (deduce {:when #{(?0 :list/item ?2) (?at = [?2])}
//!          :assert #{(?0 :<step> (list ?2 :by ?at))}})
//! (deduce {:when #{(?0 :list/name ?1)
//!                  (?0 :<step> (option ?held)) ({:source ?held :fallback []} coalesce ?3)}
//!          :assert #{(?0 :app/page {:name ?1 :items [... ?3]})}})
//! ```
//!
//! Nothing of this is stored. The relation of a step is named by what the
//! step says, whatever its variables are called, so two rules that gather the
//! same read one step, which is worked out once.

use std::collections::BTreeSet;
use std::fmt::Display;
use std::slice::from_ref;

use dialog_corpus::Relation;

use super::lower::LowerError;
use super::named::NamedDefinition;
use super::{
    Collected, Collection, Comparison, Constraint, Deduce, Definition, Fact, Fold, Formula, Items,
    Layer, Member, Names, Pick, Premise, Shape, Term, The, Write, Written,
};
use crate::corpus::{Composite, CompositeError, Value};
use crate::notation::GATHERED;
use crate::notation::fold::domain;

/// The cell of the one item a [`Collection::First`] takes apart.
const ITEM: &str = "is";

/// The relation that stands for a step's own in what its name is made of.
const HELD_OUT: &str = "dialog.n.g/own";

/// A step: what it is, under the relation it concludes.
pub(super) struct Step {
    pub named: NamedDefinition,
}

/// What a rule comes to with each gather read from a step.
#[derive(Default)]
pub(super) struct Steps {
    /// The steps, each after those it reads, and each once.
    pub(super) steps: Vec<Step>,
    /// The variables that are an entity wherever the rule holds.
    entities: BTreeSet<String>,
    /// The names of the rule's variables, and those made here.
    taken: BTreeSet<String>,
    made: usize,
}

/// Whether `when` holds a gather.
pub(super) fn gathers(when: &[Member]) -> bool {
    gathered(when).is_some()
}

/// What the first gather of `when` comes to.
pub(super) fn gathered(when: &[Member]) -> Option<Collection> {
    let mut premises = when.iter().flat_map(Member::premises);
    premises.find_map(|premise| match premise {
        Premise::Collected(held) => Some(held.into),
        _ => None,
    })
}

fn plain(name: &str) -> Term {
    Term::Variable {
        name: name.to_string(),
        kind: None,
    }
}

fn text(name: &str) -> Value {
    Value::String(name.to_string())
}

fn constant(value: Composite) -> Shape {
    Shape::Term(Term::Constant(Value::Composite(value)))
}

fn record(entries: Vec<(Value, Shape)>) -> Shape {
    Shape::Record {
        entries,
        each: None,
        rest: None,
    }
}

fn tuple(first: Vec<Shape>) -> Shape {
    Shape::Tuple(Items { first, rest: None })
}

pub(super) fn name_of(term: &Term) -> Option<&str> {
    match term {
        Term::Variable { name, .. } => Some(name),
        _ => None,
    }
}

/// Adds what `when` reads facts of to `into`, in every gather.
fn subjects(when: &[Member], into: &mut BTreeSet<String>) {
    for member in when {
        let Member::Holds(premise) = member else {
            continue;
        };
        match premise {
            Premise::Fact(fact) => into.extend(name_of(&fact.of).map(str::to_string)),
            Premise::Gathered(read) => into.extend(name_of(&read.of).map(str::to_string)),
            Premise::Collected(held) => subjects(&held.when, into),
            _ => {}
        }
    }
}

/// Adds every name in `when` to `into`, in every gather.
fn names(when: &[Member], into: &mut BTreeSet<String>) {
    for premise in when.iter().flat_map(Member::premises) {
        premise.name(into);
        if let Premise::Collected(held) = premise {
            names(&held.when, into);
            held.of.name(into);
            let terms = held.order.iter();
            into.extend(terms.filter_map(name_of).map(str::to_string));
        }
    }
}

/// Adds the names of what `member` may bind to `into`.
fn binds(member: &Member, into: &mut BTreeSet<String>) {
    match member {
        Member::Holds(Premise::Formula(formula)) => formula.output.name(into),
        Member::Holds(Premise::Collected(held)) => {
            into.extend(name_of(&held.gives).map(str::to_string));
        }
        Member::Holds(Premise::Constraint(tie)) if tie.is != Comparison::Equal => {}
        Member::Holds(premise) => premise.name(into),
        Member::Unless(_) => {}
    }
}

/// Whether a premise of `when` may give `name` nothing.
fn may_miss(when: &[Member], name: &str) -> bool {
    fn missing(shape: &Shape, name: &str) -> bool {
        match shape {
            Shape::Optional(held) => {
                let mut found = BTreeSet::new();
                held.name(&mut found);
                found.contains(name)
            }
            Shape::Record { entries, rest, .. } => {
                entries.iter().any(|(_, held)| missing(held, name))
                    || rest.as_deref().is_some_and(|rest| missing(rest, name))
            }
            Shape::Tuple(items) | Shape::List(items) => {
                items.first.iter().any(|held| missing(held, name))
            }
            _ => false,
        }
    }
    when.iter().any(|member| match member {
        Member::Holds(Premise::Fact(fact)) => missing(&fact.is, name),
        Member::Holds(Premise::Constraint(tie)) => {
            missing(&tie.left, name) || missing(&tie.right, name)
        }
        Member::Holds(Premise::Collected(held)) => {
            held.into == Collection::First && name_of(&held.gives) == Some(name)
        }
        _ => false,
    })
}

impl Steps {
    /// Of a rule of the premises `when` that writes `writes`.
    pub fn of(when: &[Member], writes: &[&Vec<Write>]) -> Self {
        let mut steps = Steps::default();
        subjects(when, &mut steps.entities);
        names(when, &mut steps.taken);
        for write in writes.iter().flat_map(|writes| writes.iter()) {
            write.name(&mut steps.taken);
            let of = name_of(&write.of).map(str::to_string);
            steps.entities.extend(of);
        }
        steps
    }

    fn fresh(&mut self) -> String {
        loop {
            self.made += 1;
            let name = format!("[g{}]", self.made);
            if self.taken.insert(name.clone()) {
                return name;
            }
        }
    }

    /// `when` with each gather read from its step.
    pub fn read(&mut self, when: &[Member]) -> Result<Vec<Member>, LowerError> {
        let mut read = Vec::with_capacity(when.len());
        for (at, member) in when.iter().enumerate() {
            match member {
                Member::Holds(Premise::Collected(held)) => {
                    // A gather gives a result for what the rest of the rule
                    // asks for, one of nothing too, or, where nothing else
                    // names what it is of, for each there is.
                    let mut beside = BTreeSet::new();
                    for (other, member) in when.iter().enumerate() {
                        if other != at {
                            binds(member, &mut beside);
                        }
                    }
                    let mut of = held.per.iter().filter_map(name_of);
                    let bound = of.all(|name| beside.contains(name));
                    self.result(held, bound, &mut read)?;
                }
                Member::Unless(premises) if gathers(from_ref(member)) => {
                    let found = premises.iter().map(super::write::spelled_premise);
                    return Err(LowerError::GatherInUnless(
                        found.collect::<Vec<_>>().join(" "),
                    ));
                }
                member => read.push(member.clone()),
            }
        }
        Ok(read)
    }

    /// A variable equal to `shape`, or the one it is.
    fn equal(&mut self, shape: &Shape, into: &mut Vec<Member>) -> Term {
        if let Shape::Term(held @ Term::Variable { kind: None, .. }) = shape {
            return held.clone();
        }
        self.named(shape.clone(), into)
    }

    fn named(&mut self, shape: Shape, into: &mut Vec<Member>) -> Term {
        let made = plain(&self.fresh());
        into.push(Member::Holds(Premise::Constraint(Constraint {
            left: Shape::Term(made.clone()),
            is: Comparison::Equal,
            right: shape,
        })));
        made
    }

    /// What `source` holds, or `fallback` where it holds nothing.
    fn or(&mut self, source: Term, fallback: Shape, gives: Term) -> Member {
        Member::Holds(Premise::Formula(Formula {
            input: record(vec![
                (text("source"), Shape::Term(source)),
                (text("fallback"), fallback),
            ]),
            name: "dialog/coalesce".into(),
            output: Shape::Term(gives),
        }))
    }

    /// The value of each of `terms`, or no bytes at all where a premise gives
    /// it none, which stands before any that has one.
    fn told(&mut self, terms: &[Term], when: &[Member], into: &mut Vec<Member>) -> Shape {
        let mut told = Vec::with_capacity(terms.len());
        for term in terms {
            let missing = name_of(term).is_some_and(|name| may_miss(when, name));
            told.push(Shape::Term(match missing {
                false => term.clone(),
                true => {
                    let held = plain(&self.fresh());
                    let none = Shape::Term(Term::Constant(Value::Bytes(Vec::new())));
                    into.push(self.or(term.clone(), none, held.clone()));
                    held
                }
            }));
        }
        tuple(told)
    }

    /// The entity the result for `of` is of: the one it is, where it is one,
    /// and that derived of the record of them.
    fn subject(&mut self, of: &[Term], into: &mut Vec<Member>) -> Term {
        if let [one] = of
            && name_of(one).is_some_and(|name| self.entities.contains(name))
        {
            return one.clone();
        }
        let mut entries: Vec<(Value, Shape)> = of
            .iter()
            .enumerate()
            .map(|(at, term)| (text(&format!("v{at}")), Shape::Term(term.clone())))
            .collect();
        // A record of nothing names no entity.
        if entries.is_empty() {
            let all = Shape::Term(Term::Constant(Value::Boolean(true)));
            entries.push((text("all"), all));
        }
        let made = plain(&self.fresh());
        into.push(Member::Holds(Premise::Formula(Formula {
            input: record(entries),
            name: "dialog/entity-from".into(),
            output: Shape::Term(made.clone()),
        })));
        made
    }

    /// The relation the step of `held` concludes, the step kept among the
    /// others.
    pub(super) fn step(&mut self, held: &Collected) -> Result<Relation, LowerError> {
        let mut when = self.read(&held.when)?;
        let row = match held.into {
            Collection::First => record(vec![(text(ITEM), held.of.clone())]),
            _ => held.of.clone(),
        };
        let row = self.equal(&row, &mut when);
        let (word, fold) = match held.into {
            Collection::Count => ("count", Fold::Count(row)),
            Collection::Distinct => ("distinct", Fold::Distinct(row)),
            Collection::Max => ("max", pick(true, row, &held.order)),
            Collection::Min => ("min", pick(false, row, &held.order)),
            Collection::List | Collection::First => {
                let by = self.told(&held.order, &held.when, &mut when);
                let by = self.named(by, &mut when);
                ("list", Fold::List { of: row, by })
            }
        };
        let of = self.subject(&held.per, &mut when);
        let step = Definition::Deduce(Deduce {
            when,
            assert: vec![Write {
                layer: Layer::Unsaid,
                pick: Pick::One,
                the: The::Relation(relation(HELD_OUT)?),
                of,
                is: Written::Fold(fold),
                among: Vec::new(),
            }],
            names: Names::new(),
        });
        let unnamed = |error: &dyn Display| LowerError::Step(error.to_string());
        let named = step.named().map_err(|error| unnamed(&error))?;
        let hash = named.value().reference();
        let the = format!("{}/{word}", domain(GATHERED, hash.as_bytes().as_slice()));
        let the = relation(&the)?;
        let kept = |step: &Step| concludes(&step.named) == Some(&the);
        if !self.steps.iter().any(kept) {
            let mut definition = named.definition().clone();
            if let Definition::Deduce(rule) = &mut definition {
                for write in &mut rule.assert {
                    write.the = The::Relation(the.clone());
                }
            }
            let named =
                NamedDefinition::as_numbered(definition).map_err(|error| unnamed(&error))?;
            self.steps.push(Step { named });
        }
        Ok(the)
    }

    /// The premises that give what `held` comes to. `bound` says that the rest
    /// of the rule gives what it is of.
    fn result(
        &mut self,
        held: &Collected,
        bound: bool,
        into: &mut Vec<Member>,
    ) -> Result<(), LowerError> {
        let the = self.step(held)?;
        let of = self.subject(&held.per, into);
        let read = |is: Shape| {
            Member::Holds(Premise::Fact(Fact {
                layer: Layer::Unsaid,
                pick: Pick::One,
                the: The::Relation(the.clone()),
                of: of.clone(),
                is,
                deduced: None,
                among: Vec::new(),
            }))
        };
        let of_none = |held: Result<Composite, _>| {
            held.map(constant)
                .map_err(|error: CompositeError| LowerError::Step(error.to_string()))
        };
        // What the read gives, where more is done with it than to take it.
        let last = held.into == Collection::First;
        let rows = match last {
            true => plain(&self.fresh()),
            false => held.gives.clone(),
        };
        // The greatest and the least of nothing are no value.
        let picks = matches!(held.into, Collection::Max | Collection::Min);
        if !bound || picks {
            into.push(read(Shape::Term(rows.clone())));
        } else {
            let found = plain(&self.fresh());
            into.push(read(Shape::Optional(Box::new(Shape::Term(found.clone())))));
            let none = match held.into {
                Collection::Count => Shape::Term(Term::Constant(Value::UnsignedInt(0))),
                Collection::Distinct => {
                    let none = of_none(Composite::set([]))?;
                    Shape::Term(self.named(none, into))
                }
                Collection::List | Collection::Max | Collection::Min => {
                    let none = of_none(Composite::tuple([]))?;
                    Shape::Term(self.named(none, into))
                }
                Collection::First => {
                    let item = Composite::map([]).map(Value::Composite);
                    let none = of_none(item.and_then(|item| Composite::tuple([item])))?;
                    Shape::Term(self.named(none, into))
                }
            };
            into.push(self.or(found, none, rows.clone()));
        }
        if held.into == Collection::First {
            let item = Shape::Optional(Box::new(Shape::Term(held.gives.clone())));
            into.push(Member::Holds(Premise::Constraint(Constraint {
                left: Shape::Term(rows),
                is: Comparison::Equal,
                right: Shape::Tuple(Items {
                    first: vec![record(vec![(text(ITEM), item)])],
                    rest: Some(Term::Blank { kind: None }),
                }),
            })));
        }
        Ok(())
    }
}

/// The greatest or the least of `of`, ranked by itself.
fn pick(greatest: bool, of: Term, order: &[Term]) -> Fold {
    Fold::Pick {
        greatest,
        of,
        by: order.first().cloned(),
        fits: None,
    }
}

fn relation(name: &str) -> Result<Relation, LowerError> {
    name.parse().map_err(|_| LowerError::Step(name.to_string()))
}

/// The relation the step `named` concludes.
fn concludes(named: &NamedDefinition) -> Option<&Relation> {
    match named.definition() {
        Definition::Deduce(rule) => rule.assert.iter().find_map(|write| match &write.the {
            The::Relation(the) => Some(the),
            The::Entry { .. } => None,
        }),
        Definition::Induce(_) => None,
    }
}

#[cfg(test)]
mod tests;
