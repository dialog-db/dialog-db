//! A rule that reads what other rules fold, as one that gathers it itself.
//!
//! A notation that writes a count among the premises of a rule, `(?b
//! :board/score* (count ?n))`, may compile it as two rules: one that concludes
//! the count under a relation of its own, and one that reads the relation.
//! They are one rule all the same, and [`Definition::gathering`] says it as
//! one, which is how it is stored.

use std::collections::{BTreeMap, BTreeSet};
use std::slice::from_ref;

use dialog_corpus::Relation;

use super::settle::terms;
use super::{
    Collected, Collection, Comparison, Constraint, Deduce, Definition, Fact, Fold, Kind, Member,
    Premise, Shape, Term, The, Write, Written,
};
use crate::corpus::{Type as ValueType, Value};

/// The rule folding a relation, as what is gathered of one entity.
struct Folded<'a> {
    when: &'a [Member],
    /// The entity it concludes the fold of: a variable, or the one entity that
    /// a fold of all there are is said of.
    of: &'a Term,
    is: &'a Term,
    /// What one is taken by, where not by itself.
    by: Option<&'a Term>,
    into: Collection,
}

impl<'a> Folded<'a> {
    fn read(definition: &'a Definition) -> Option<Self> {
        let Definition::Deduce(Deduce { when, assert, .. }) = definition else {
            return None;
        };
        let [
            Write {
                of: of @ (Term::Variable { .. } | Term::Constant(_)),
                is: Written::Fold(fold),
                ..
            },
        ] = assert.as_slice()
        else {
            return None;
        };
        let (is, by, into) = match fold {
            Fold::Count(is) => (is, None, Collection::Count),
            Fold::Distinct(is) => (is, None, Collection::Distinct),
            Fold::Pick {
                greatest,
                of: is,
                by,
                fits,
            } if fits.iter().all(|fits| typed(when, is, fits)) => match greatest {
                true => (is, by.as_ref(), Collection::Max),
                false => (is, by.as_ref(), Collection::Min),
            },
            _ => return None,
        };
        Some(Folded {
            when,
            of,
            is,
            by,
            into,
        })
    }

    /// What it folds of `of`, given as `gives`, each other variable of it one
    /// that is not `taken`.
    fn of(&self, of: &Term, gives: Term, taken: &mut BTreeSet<String>) -> Collected {
        let mut made: BTreeMap<String, String> = BTreeMap::new();
        let mut rename = |term: &mut Term| {
            let Term::Variable { name, kind } = term else {
                return;
            };
            if matches!(self.of, Term::Variable { name: one, .. } if name == one) {
                let kind = kind.take();
                *term = of.clone();
                if let Term::Variable { kind: said, .. } = term {
                    *said = kind;
                }
                return;
            }
            let own = made.entry(name.clone()).or_insert_with(|| {
                (0..)
                    .map(|at| format!("{name}[gather{at}]"))
                    .find(|own| taken.insert(own.clone()))
                    .unwrap_or_default()
            });
            name.clone_from(own);
        };
        let mut when = self.when.to_vec();
        for premise in when.iter_mut().flat_map(Member::premises_mut) {
            terms(premise, &mut |term, _| rename(term));
        }
        let mut is = self.is.clone();
        rename(&mut is);
        let mut order: Vec<Term> = self.by.cloned().into_iter().collect();
        order.iter_mut().for_each(&mut rename);
        Collected {
            of: Shape::Term(is),
            per: match of {
                Term::Variable { name, .. } => vec![Term::Variable {
                    name: name.clone(),
                    kind: None,
                }],
                _ => Vec::new(),
            },
            order,
            when,
            into: self.into,
            gives,
        }
    }
}

impl Definition {
    /// This rule with each read of a relation one of `folds` concludes said as
    /// what that rule gathers. A read of what may be missing, with the value
    /// of a group of none beside it, `({:value ?held :default 0} coalesce
    /// ?n)`, is the gather alone, which has that value itself. A relation that
    /// is read in an `unless`, or by more than a term, is left as it is read.
    pub fn gathering(mut self, folds: &BTreeMap<Relation, Definition>) -> Definition {
        let folds: BTreeMap<&Relation, Folded<'_>> = folds
            .iter()
            .filter_map(|(the, rule)| Some((the, Folded::read(rule)?)))
            .collect();
        let when = match &mut self {
            Definition::Deduce(rule) => &mut rule.when,
            Definition::Induce(rule) => &mut rule.when,
        };
        let mut taken = BTreeSet::new();
        named(when, &mut taken);
        gather(when, &folds, &mut taken);
        self
    }
}

/// Whether a fact of `when` reads `held` as `fits` types it, so that everything
/// found for it fits.
fn typed(when: &[Member], held: &Term, fits: &Shape) -> bool {
    let (Term::Variable { name, .. }, Shape::Term(Term::Blank { kind: said })) = (held, fits)
    else {
        return false;
    };
    when.iter().any(|member| {
        matches!(member, Member::Holds(Premise::Fact(Fact {
            is: Shape::Term(Term::Variable { name: read, kind }),
            ..
        })) if read == name && kind == said)
    })
}

/// Adds every name in `when` to `into`.
fn named(when: &[Member], into: &mut BTreeSet<String>) {
    let mut when = when.to_vec();
    for premise in when.iter_mut().flat_map(Member::premises_mut) {
        terms(premise, &mut |term, _| {
            if let Term::Variable { name, .. } = term {
                into.insert(name.clone());
            }
        });
    }
}

fn gather(
    when: &mut Vec<Member>,
    folds: &BTreeMap<&Relation, Folded<'_>>,
    taken: &mut BTreeSet<String>,
) {
    for member in when.iter_mut() {
        if let Member::Holds(Premise::Collected(held)) = member {
            gather(&mut held.when, folds, taken);
        }
    }
    let mut at = 0;
    while at < when.len() {
        let Some((folded, fact)) = (match &when[at] {
            Member::Holds(Premise::Fact(fact)) => match &fact.the {
                The::Relation(the) => (folds.get(the))
                    // One of all there are is read of the one entity it is said of.
                    .filter(|folded| {
                        matches!(folded.of, Term::Variable { .. }) || *folded.of == fact.of
                    })
                    .map(|folded| (folded, fact.clone())),
                The::Entry { .. } => None,
            },
            _ => None,
        }) else {
            at += 1;
            continue;
        };
        let gives = match &fact.is {
            Shape::Term(gives) => Some(gives.clone()),
            Shape::Optional(held) => match &**held {
                Shape::Term(Term::Variable { name, .. }) => or_none(when, &fact, name),
                _ => None,
            },
            _ => None,
        };
        if let Some(gives) = gives
            && let Some(place) = when.iter().position(|member| reads(member, &fact))
        {
            // What says the value of a group of none is gone from before it.
            at = place;
            // What it gives has no type in the gather. A count is a natural
            // number, the greatest is of the type of what is gathered, and any
            // other type said of it is a condition.
            let kind = match &gives {
                Term::Variable { kind, .. } => kind.clone(),
                _ => None,
            };
            let gives = match gives {
                Term::Variable { name, .. } => Term::Variable { name, kind: None },
                // A gather gives a variable, and one written out is what that is.
                other => {
                    let name = (0..)
                        .map(|at| format!("gathered{at}"))
                        .find(|name| taken.insert(name.clone()))
                        .unwrap_or_default();
                    let gives = Term::Variable { name, kind: None };
                    if !matches!(other, Term::Blank { .. }) {
                        when.push(Member::Holds(Premise::Constraint(Constraint {
                            left: Shape::Term(gives.clone()),
                            is: Comparison::Equal,
                            right: Shape::Term(other),
                        })));
                    }
                    gives
                }
            };
            let natural = matches!(&kind, Some(Kind::Type(word)) if word.value_type() == ValueType::UnsignedInt);
            let elects = matches!(folded.into, Collection::Max | Collection::Min);
            if kind.is_some() && !elects && (folded.into != Collection::Count || !natural) {
                let mut typed = gives.clone();
                if let Term::Variable { kind: said, .. } = &mut typed {
                    *said = kind;
                }
                when.push(Member::Holds(Premise::Typed(typed)));
            }
            // What it gathers may be read of another such relation in turn.
            let mut held = folded.of(&fact.of, gives, taken);
            gather(&mut held.when, folds, taken);
            when[place] = Member::Holds(Premise::Collected(Box::new(held)));
        }
        at += 1;
    }
}

fn reads(member: &Member, fact: &Fact) -> bool {
    matches!(member, Member::Holds(Premise::Fact(read)) if read == fact)
}

/// The result of the one premise of `when` that gives what `held` holds or the
/// value of a group of none, taken out with what says that value. `None` where
/// something else reads `held`.
fn or_none(when: &mut Vec<Member>, fact: &Fact, held: &str) -> Option<Term> {
    let is = |shape: &Shape, name: &str| matches!(shape, Shape::Term(Term::Variable { name: read, .. }) if read == name);
    let mentions = |member: &Member, name: &str| {
        let mut names = BTreeSet::new();
        named(from_ref(member), &mut names);
        names.contains(name)
    };
    let mut readers = when
        .iter()
        .enumerate()
        .filter(|(_, member)| !reads(member, fact) && mentions(member, held));
    let (at, reader) = readers.next()?;
    if readers.next().is_some() {
        return None;
    }
    let Member::Holds(Premise::Formula(formula)) = reader else {
        return None;
    };
    let Shape::Record { entries, .. } = &formula.input else {
        return None;
    };
    let cell = |of: &str| {
        let named = |key: &Value| matches!(key, Value::String(key) if key == of);
        entries
            .iter()
            .find_map(|(key, held)| named(key).then_some(held))
    };
    if formula.name != "dialog/coalesce" || !cell("value").is_some_and(|source| is(source, held)) {
        return None;
    }
    let Shape::Term(gives) = formula.output.clone() else {
        return None;
    };
    let none = match cell("default") {
        Some(Shape::Term(Term::Variable { name, .. })) => Some(name.clone()),
        _ => None,
    };
    when.remove(at);
    // The empty set is said by an equality of its own.
    if let Some(none) = none {
        let said: Vec<usize> = (0..when.len())
            .filter(|at| mentions(&when[*at], &none))
            .collect();
        if let [at] = said.as_slice()
            && matches!(&when[*at], Member::Holds(Premise::Constraint(tie))
                if tie.is == Comparison::Equal && (is(&tie.left, &none) || is(&tie.right, &none)))
        {
            when.remove(*at);
        }
    }
    Some(gives)
}
