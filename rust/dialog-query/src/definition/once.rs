//! What a definition says once: each premise, and as `_` each variable that is
//! named once.
//!
//! The two rest on each other. A premise that is said twice can hold the only
//! two uses of a variable, and one whose variable is blanked can be another
//! said again. A peer can make each such step lead to one more, so none goes
//! over the rule again: a premise is known by a sum over its variables, which
//! one of them is taken from, and a variable by how often it is still named.
//! So the time goes by the size of the rule.
//!
//! A variable in a set keeps its name. Its member is told from the others by
//! it: `#{?0 ?1}` is a set of two, and `#{_ _}` would be a set of one.

use super::settle::{terms, terms_of};
use super::write::{member, shape};
use super::{
    Collected, Comparison, Constraint, Fact, Fold, Gathered, Layer, Member, Premise, Shape, Term,
    WriteError,
};
use std::collections::hash_map::RandomState;
use std::collections::{BTreeSet, HashMap};
use std::hash::BuildHasher;

type Reference = [u8; 32];

/// Leaves each member of `when` in it once, and makes `_` of each variable
/// that is named once in it and is not one of `written`. All else in `when` is said
/// in one way already, but for the side an `=` begins with.
pub(super) fn once(when: &mut Vec<Member>, written: &BTreeSet<String>) -> Result<(), WriteError> {
    let mut rule = Rule::default();
    for (at, held) in when.iter().enumerate() {
        rule.add(at, held, written)?;
    }
    rule.settle();
    let mut at = 0;
    when.retain(|_| {
        at += 1;
        rule.members[at - 1].stands
    });
    let kept = rule.members.iter().filter(|member| member.stands);
    for (held, member) in when.iter_mut().zip(kept) {
        let mut places = member.places.iter().map(|place| &rule.places[*place]);
        let mut next = places.next();
        let mut blank = |at: usize| {
            let here = next.filter(|place| place.at == at);
            if here.is_some() {
                next = places.next();
            }
            here.is_some_and(|place| !place.named)
        };
        // A layer stays the variable it is: with `_` the read would find what
        // rules conclude too. Its place comes before those of the terms.
        let mut at = LAYER;
        #[allow(
            clippy::explicit_counter_loop,
            reason = "the terms of a premise count too"
        )]
        for premise in held.premises_mut() {
            blank(at);
            terms(premise, &mut |term, _| {
                at += 1;
                if let Term::Variable { kind, .. } = term
                    && blank(at)
                {
                    *term = Term::Blank { kind: kind.take() };
                }
            });
            at += 1;
        }
    }
    Ok(())
}

/// Where the layer of the first fact stands. Its terms follow, in the order
/// [`terms`] meets them in, and then the layer of the next.
const LAYER: usize = 0;

/// A place that names a variable.
struct Place {
    member: usize,
    /// Which place of the member it is.
    at: usize,
    variable: usize,
    /// Whether it is in the second side of an `=`.
    second: bool,
    /// The type said of it, where that goes with the variable: under
    /// `:deduced`, which is left out where nothing is named.
    kind: Option<Reference>,
    /// Whether `_` can stand there.
    open: bool,
    /// Whether it still names its variable.
    named: bool,
}

/// A member with each of its variables as `_`, and what tells it from another
/// that is the same so.
struct Said {
    /// The reference of it, or of each side of an `=`, which has no first.
    sides: [Reference; 2],
    /// Where the second side begins.
    middle: usize,
    absent: bool,
    equal: bool,
    /// For each side, the sum of the hashes of the variables it names, each
    /// with its place.
    sums: [u64; 2],
    places: Vec<usize>,
    stands: bool,
}

/// How often a variable is named.
#[derive(Default)]
struct Uses {
    count: usize,
    /// The sum of the places that name it: the place, where there is one.
    places: usize,
    /// Whether a write names it, so that it is never `_`.
    written: bool,
}

#[derive(Default)]
struct Rule {
    members: Vec<Said>,
    places: Vec<Place>,
    names: HashMap<String, usize>,
    uses: Vec<Uses>,
    hashes: RandomState,
    /// The members that stand, by what they say.
    known: HashMap<u64, Vec<usize>>,
}

impl Rule {
    fn add(
        &mut self,
        at: usize,
        held: &Member,
        written: &BTreeSet<String>,
    ) -> Result<(), WriteError> {
        let holds = matches!(held, Member::Holds(_));
        let mut bare = held.clone();
        let mut places = Vec::new();
        let place =
            |rule: &mut Self, places: &mut Vec<usize>, name: &str, stands: usize, open: bool| {
                let variable = match rule.names.get(name) {
                    Some(variable) => *variable,
                    None => {
                        rule.names.insert(name.to_string(), rule.uses.len());
                        rule.uses.push(Uses {
                            written: written.contains(name),
                            ..Uses::default()
                        });
                        rule.uses.len() - 1
                    }
                };
                let index = rule.places.len();
                rule.places.push(Place {
                    member: at,
                    at: stands,
                    variable,
                    second: false,
                    kind: None,
                    open,
                    named: true,
                });
                rule.uses[variable].count += 1;
                rule.uses[variable].places += index;
                places.push(index);
            };
        // Each premise has a place for its layer and one for each term. Those
        // of a set stand in one order ([`gathered`]), so the places are the
        // same however the set was written.
        let mut stands = LAYER;
        #[allow(
            clippy::explicit_counter_loop,
            reason = "the terms of a premise count too"
        )]
        for premise in bare.premises_mut() {
            if let Premise::Fact(Fact { layer, .. }) | Premise::Gathered(Gathered { layer, .. }) =
                premise
                && let Layer::Variable(name) = &*layer
            {
                // This one reads the facts stored in each layer, and `_` what
                // rules conclude beside them.
                place(self, &mut places, name, stands, false);
                *layer = Layer::Unsaid;
            }
            terms(premise, &mut |term, inside| {
                stands += 1;
                if let Term::Variable { name, kind } = term {
                    place(self, &mut places, name, stands, !inside);
                    *term = Term::Blank { kind: kind.take() };
                }
            });
            if let Premise::Collected(held) = premise {
                named(held);
            }
            // What it gathers into is a variable, so here it has one name.
            if let Premise::Gathered(Gathered {
                is:
                    Fold::Count(Term::Variable { name, .. })
                    | Fold::Distinct(Term::Variable { name, .. }),
                ..
            }) = premise
            {
                place(self, &mut places, name, stands + 1, false);
                *name = "0".to_string();
            }
            // Either is what a read takes that does not ask.
            if let Premise::Fact(fact) = premise
                && let Some(asked @ Term::Blank { kind }) = &fact.deduced
            {
                if kind.is_some()
                    && let Some(last) = places.last()
                    && self.places[*last].at == stands
                {
                    let kind = shape(&Shape::Term(asked.clone()))?.value()?;
                    self.places[*last].kind = Some(*kind.reference().as_bytes());
                }
                fact.deduced = None;
            }
            stands += 1;
        }
        let mut middle = usize::MAX;
        let equal = if let [
            Premise::Constraint(Constraint {
                left,
                is: Comparison::Equal,
                right,
            }),
        ] = bare.premises_mut()
        {
            let mut first = LAYER;
            terms_of(left, false, &mut |_, _| first += 1);
            middle = first;
            let side = |held| -> Result<Reference, WriteError> {
                Ok(*shape(held)?.value()?.reference().as_bytes())
            };
            Some(side(left).and_then(|left| Ok([left, side(right)?])))
        } else {
            None
        };
        let is_equal = equal.is_some();
        let sides =
            equal.unwrap_or_else(|| Ok([*member(&bare)?.value()?.reference().as_bytes(), [0; 32]]));
        let sides = match sides {
            Ok(sides) => sides,
            // Said of what the author wrote.
            Err(error) => {
                member(held)?.value()?;
                return Err(error);
            }
        };
        let mut sums = [0u64; 2];
        for index in &places {
            let place = &mut self.places[*index];
            place.second = place.at > middle;
            let sum = &mut sums[usize::from(place.second)];
            *sum = sum.wrapping_add(self.hashes.hash_one(key(place, middle)));
        }
        self.members.push(Said {
            sides,
            middle,
            absent: !holds,
            equal: is_equal,
            sums,
            places,
            stands: true,
        });
        Ok(())
    }

    /// Goes on until each member stands once and no variable is left to blank.
    fn settle(&mut self) {
        let mut left = Vec::new();
        for at in 0..self.members.len() {
            self.place(at, &mut left);
        }
        left.extend(0..self.uses.len());
        while let Some(variable) = left.pop() {
            let uses = &self.uses[variable];
            if uses.count != 1 || uses.written || !self.places[uses.places].open {
                continue;
            }
            let index = uses.places;
            let at = self.places[index].member;
            self.forget(at);
            let middle = self.members[at].middle;
            let place = &mut self.places[index];
            place.named = false;
            let sum = &mut self.members[at].sums[usize::from(place.second)];
            *sum = sum.wrapping_sub(self.hashes.hash_one(key(place, middle)));
            self.uses[variable].count = 0;
            self.place(at, &mut left);
        }
    }

    /// What the member is found by.
    fn hash(&self, at: usize) -> u64 {
        let said = &self.members[at];
        let side = |side: usize| self.hashes.hash_one((said.sides[side], said.sums[side]));
        let sides = side(0).wrapping_add(side(1));
        self.hashes.hash_one((said.absent, said.equal, sides))
    }

    /// Takes the member out of those that are known.
    fn forget(&mut self, at: usize) {
        let hash = self.hash(at);
        if let Some(known) = self.known.get_mut(&hash) {
            known.retain(|known| *known != at);
        }
    }

    /// Leaves the member out where another says the same, and adds to `left`
    /// the variables that are then named once.
    fn place(&mut self, at: usize, left: &mut Vec<usize>) {
        let hash = self.hash(at);
        let known = self.known.get(&hash);
        if !known.is_some_and(|known| known.iter().any(|other| self.same(at, *other))) {
            self.known.entry(hash).or_default().push(at);
            return;
        }
        self.members[at].stands = false;
        for index in &self.members[at].places {
            let place = &self.places[*index];
            if place.named {
                let uses = &mut self.uses[place.variable];
                uses.count -= 1;
                uses.places -= *index;
                if uses.count == 1 {
                    left.push(place.variable);
                }
            }
        }
    }

    /// Whether two members say the same, not by their hashes.
    fn same(&self, one: usize, other: usize) -> bool {
        let (one, other) = (&self.members[one], &self.members[other]);
        if (one.absent, one.equal) != (other.absent, other.equal) {
            return false;
        }
        let side = |said: &'_ Said, second: bool| {
            let middle = said.middle;
            let places = said.places.iter().map(|place| &self.places[*place]);
            places
                .filter(|place| place.named && place.second == second)
                .map(|place| key(place, middle))
                .collect::<Vec<_>>()
        };
        let sides = |said: &Said| {
            [false, true].map(|second| (said.sides[usize::from(second)], side(said, second)))
        };
        let (equal, one, [first, second]) = (one.equal, sides(one), sides(other));
        one[0] == first && one[1] == second || equal && one[0] == second && one[1] == first
    }
}

/// Gives one name to each variable `held` can't be written without, where it is
/// `_`.
fn named(held: &mut Collected) {
    let one = |term: &mut Term| {
        if matches!(term, Term::Blank { .. }) {
            *term = Term::Variable {
                name: "0".to_string(),
                kind: None,
            };
        }
    };
    let Collected {
        per,
        order,
        once,
        when,
        gives,
        ..
    } = held;
    let terms = per.iter_mut().chain(order).chain(once);
    terms.chain([gives]).for_each(one);
    for premise in when.iter_mut().flat_map(Member::premises_mut) {
        match premise {
            Premise::Collected(inner) => named(inner),
            Premise::Gathered(Gathered {
                is: Fold::Count(of) | Fold::Distinct(of),
                ..
            }) => one(of),
            _ => {}
        }
    }
}

/// A variable with its place in its side of the member, which has its second
/// side after `middle`.
fn key(place: &Place, middle: usize) -> (usize, usize, Option<Reference>) {
    let at = match place.second {
        true => place.at - middle,
        false => place.at,
    };
    (at, place.variable, place.kind)
}
