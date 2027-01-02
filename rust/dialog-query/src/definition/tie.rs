//! A number that `=` ties to a variable, put in the variable's place.

use super::settle::{terms, terms_of};
use super::word::{OPTION, is_number, word};
use super::{
    Comparison, Constraint, Fact, Formula, Gathered, Items, Kind, Layer, Member, Pick, Premise,
    Shape, Term, The, Write, Written,
};
use crate::corpus::{Composite, CompositeError, Value};
use std::collections::{BTreeMap, BTreeSet};

/// Puts each number a member of `when` ties to a variable in the place of that
/// variable, with the type said of the variable there, and leaves the tie out:
/// `{:is (integer ?0)}` beside `(?0 = 4)` is `{:is (integer 4)}`. An `=` that
/// becomes one of a number with itself is left out too.
///
/// A variable stays where a number cannot stand in every place that names it
/// ([`Uses::open`]), where it is tied to two numbers, and where no premise
/// would be left that must hold.
pub(super) fn untied(
    when: &mut Vec<Member>,
    writes: &mut [&mut Vec<Write>],
) -> Result<(), CompositeError> {
    let mut uses = Uses::default();
    for member in when.iter_mut().filter(|member| tie(member).is_none()) {
        member
            .premises_mut()
            .iter_mut()
            .for_each(|premise| uses.premise(premise));
    }
    for write in writes.iter_mut().flat_map(|writes| writes.iter_mut()) {
        uses.write(write);
    }
    let numbers = numbers(when, &uses.open)?;
    let mut kept = Vec::new();
    for member in when.iter() {
        if tie(member).is_some_and(|(name, _)| numbers.contains_key(name)) {
            continue;
        }
        let mut member = member.clone();
        for premise in member.premises_mut() {
            terms(premise, &mut |term, _| place(term, &numbers));
        }
        if !itself(&member)? {
            kept.push(member);
        }
    }
    if !kept.iter().any(|member| matches!(member, Member::Holds(_))) {
        return Ok(());
    }
    *when = kept;
    for write in writes.iter_mut().flat_map(|writes| writes.iter_mut()) {
        if let Written::Each(is) = &mut write.is {
            terms_of(is, false, &mut |term, _| place(term, &numbers));
        }
    }
    Ok(())
}

/// The number of each variable that one can stand for: what `when` ties it to,
/// or to a variable that has one, `(?0 = ?1) (?1 = 4)`. `open` are those that
/// stay. The numbers go from variable to variable a step at a time, so that
/// which has one rests on no order.
fn numbers(
    when: &[Member],
    open: &BTreeSet<String>,
) -> Result<BTreeMap<String, Value>, CompositeError> {
    let mut tied: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    for (one, other) in when.iter().filter_map(joined) {
        tied.entry(one).or_default().push(other);
        tied.entry(other).or_default().push(one);
    }
    let mut numbers = BTreeMap::new();
    let mut reached: BTreeSet<&str> = open.iter().map(String::as_str).collect();
    let mut next: Vec<(&str, &Value)> = when.iter().filter_map(tie).collect();
    while !next.is_empty() {
        let mut step: BTreeMap<&str, Option<&Value>> = BTreeMap::new();
        for (name, number) in next.drain(..) {
            if reached.contains(name) {
                continue;
            }
            let held = step.entry(name).or_insert(Some(number));
            if let Some(other) = held
                && !same(other, number)?
            {
                *held = None;
            }
        }
        for (name, number) in step {
            reached.insert(name);
            let Some(number) = number else { continue };
            numbers.insert(name.to_string(), number.clone());
            let beside = tied.get(name).into_iter().flatten();
            next.extend(beside.map(|other| (*other, number)));
        }
    }
    Ok(numbers)
}

/// The two variables `member` ties, `(?0 = ?1)`.
fn joined(member: &Member) -> Option<(&str, &str)> {
    match member {
        Member::Holds(Premise::Constraint(Constraint {
            left:
                Shape::Term(Term::Variable {
                    name: left,
                    kind: None,
                }),
            is: Comparison::Equal,
            right:
                Shape::Term(Term::Variable {
                    name: right,
                    kind: None,
                }),
        })) => Some((left, right)),
        _ => None,
    }
}

/// The variable and the number `member` ties, `(?0 = 4)` or `(4 = ?0)`.
fn tie(member: &Member) -> Option<(&str, &Value)> {
    let Member::Holds(Premise::Constraint(Constraint {
        left: Shape::Term(left),
        is: Comparison::Equal,
        right: Shape::Term(right),
    })) = member
    else {
        return None;
    };
    match (left, right) {
        (Term::Variable { name, kind: None }, Term::Constant(number))
        | (Term::Constant(number), Term::Variable { name, kind: None })
            if is_number(number) =>
        {
            Some((name, number))
        }
        _ => None,
    }
}

/// Whether `member` says that a number is itself.
fn itself(member: &Member) -> Result<bool, CompositeError> {
    match member {
        Member::Holds(Premise::Constraint(Constraint {
            left: Shape::Term(Term::Constant(left)),
            is: Comparison::Equal,
            right: Shape::Term(Term::Constant(right)),
        })) if is_number(left) && is_number(right) => same(left, right),
        _ => Ok(false),
    }
}

/// Whether two numbers are one in a value, as `4` and `4.0` are.
fn same(one: &Value, other: &Value) -> Result<bool, CompositeError> {
    let held = |number: &Value| Composite::tuple([number.clone()]);
    Ok(held(one)?.to_bytes() == held(other)?.to_bytes())
}

/// Puts the number of the variable `term` in its place.
fn place(term: &mut Term, numbers: &BTreeMap<String, Value>) {
    let Term::Variable { name, kind } = term else {
        return;
    };
    let Some(number) = numbers.get(name) else {
        return;
    };
    *term = match kind {
        Some(Kind::Type(kind)) => Term::Number {
            kind: *kind,
            value: number.clone(),
        },
        _ => Term::Constant(number.clone()),
    };
}

/// The variables that a number cannot stand for everywhere.
#[derive(Default)]
struct Uses {
    /// Those named as an entity, a layer, a key, a rest, under `option`, in a
    /// set, in the shape of each part after `...`, by a fold, by a type or a
    /// kind of node alone, under `dialog/claim-max` or `dialog/claim-min`, which pick
    /// before they compare, or with a type that is of no number.
    open: BTreeSet<String>,
}

impl Uses {
    fn open(&mut self, term: &Term) {
        if let Term::Variable { name, .. } = term {
            self.open.insert(name.clone());
        }
    }

    /// Every variable of `shape` stays.
    fn every(&mut self, shape: &mut Shape) {
        terms_of(shape, false, &mut |term, _| self.open(term));
    }

    fn relation(&mut self, the: &The) {
        if let The::Entry { name, .. } = the {
            self.open(name);
        }
    }

    fn layer(&mut self, layer: &Layer) {
        if let Layer::Variable(name) = layer {
            self.open.insert(name.clone());
        }
    }

    fn premise(&mut self, premise: &mut Premise) {
        match premise {
            Premise::Fact(Fact {
                layer,
                pick,
                the,
                of,
                is,
                deduced,
                among: _,
            }) => {
                self.layer(layer);
                self.relation(the);
                self.open(of);
                deduced.iter().for_each(|deduced| self.open(deduced));
                match pick {
                    Pick::One | Pick::Many => self.shape(is),
                    Pick::Max | Pick::Min => self.every(is),
                }
            }
            Premise::Constraint(Constraint { left, right, .. }) => {
                self.shape(left);
                self.shape(right);
            }
            Premise::Formula(Formula { input, output, .. }) => {
                self.shape(input);
                self.shape(output);
            }
            Premise::Typed(term) | Premise::Node { of: term, .. } => self.open(term),
            Premise::Gathered(Gathered {
                layer, the, of, is, ..
            }) => {
                self.layer(layer);
                self.relation(the);
                self.open(of);
                is.terms().into_iter().for_each(|term| self.open(term));
            }
            // A gather names what it groups by and is ordered by.
            Premise::Collected(_) => terms(premise, &mut |term, _| self.open(term)),
        }
    }

    fn write(&mut self, write: &mut Write) {
        self.layer(&write.layer);
        self.relation(&write.the);
        self.open(&write.of);
        match &mut write.is {
            Written::Each(is) => self.shape(is),
            Written::Fold(fold) => fold.terms().into_iter().for_each(|term| self.open(term)),
        }
    }

    fn shape(&mut self, shape: &mut Shape) {
        match shape {
            Shape::Term(term) => {
                let number = match &*term {
                    Term::Variable {
                        kind: Some(Kind::Type(kind)),
                        ..
                    } => kind.is_number(),
                    Term::Variable { kind, .. } => kind.is_none(),
                    _ => true,
                };
                if !number {
                    self.open(term);
                }
            }
            Shape::Optional(_) | Shape::Spread(_) | Shape::Set(_) => self.every(shape),
            Shape::Record {
                entries,
                each,
                rest,
            } => {
                entries.iter_mut().for_each(|(_, held)| self.shape(held));
                if let Some(each) = each {
                    self.open(&each.0);
                    self.shape(&mut each.1);
                }
                rest.iter_mut().for_each(|rest| self.every(rest));
            }
            // What a backtick says may be left out is a list there.
            Shape::List(items) if may_be_missing(items) => self.every(shape),
            Shape::Tuple(Items { first, rest }) | Shape::List(Items { first, rest }) => {
                first.iter_mut().for_each(|held| self.shape(held));
                rest.iter().for_each(|rest| self.open(rest));
            }
        }
    }
}

/// Whether `items`, of a list under a quasiquote, are what a form may leave
/// out, `(option ?0)`: read as any other list there.
fn may_be_missing(items: &Items) -> bool {
    matches!(
        items.first.first(),
        Some(Shape::Term(Term::Constant(opens))) if word(opens) == Some(OPTION)
    )
}
