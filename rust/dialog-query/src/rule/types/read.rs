//! Which members the premises of a rule read out of a record.
//!
//! A record that is built leaves out a member whose variable is absent. One
//! that is read has to hold every member its pattern names, or the premise
//! does not hold. A pattern says neither: `(?r = {:y ?y})` reads `?r` where
//! another premise gives it, and builds it where none does. The same holds
//! of a part of a pattern, which is read where the value that stands in its
//! place in another pattern is given: in `(?q = {:a ?r}) (?q = {:a {:y ?y}})`
//! the record under `:a` is `?r`.
//!
//! So the places of the patterns, and the variables, are put into classes
//! that stand for one value: the two sides of an equality are one, and with
//! two maps or lists that are one, their parts at each key or index. What a
//! premise finds or computes, and what is written out, is given; and with a
//! map or a list that is given, its parts are. A record built of given parts
//! is not itself given. The classes are the least that the equalities make,
//! so they are the same in whatever order the premises stand.

use std::collections::{HashMap, HashSet};
use std::mem::take;

use crate::Premise;
use crate::Proposition;
use crate::Requirement;
use crate::Term;
use crate::constraint::Constraint;
use crate::pattern::Pattern;
use crate::types::Any;

/// The variables that are a member, written with no type, of a record some
/// premise of `premises` reads.
pub(super) fn read_members(premises: &[Premise]) -> HashSet<String> {
    let mut places = Places::default();
    for premise in premises {
        let Premise::Assert(proposition) = premise else {
            continue;
        };
        if let Proposition::Constraint(Constraint::Equality(equality)) = proposition {
            let this = places.pattern(&equality.this);
            let is = places.pattern(&equality.is);
            places.equal(this, is);
            continue;
        }
        let params = premise.parameters();
        for (slot, field) in premise.schema().iter() {
            // An input is what the premise is given, not what it gives.
            if field.requirement == Requirement::Required(None) {
                continue;
            }
            let place = match params.slot(slot) {
                Some((_, Some(pattern))) => places.pattern(pattern),
                Some((param, None)) => places.term(param),
                None => continue,
            };
            places.give(place);
        }
    }
    places.settle();
    places.members()
}

/// Where a part stands in a map or a list.
#[derive(Clone, PartialEq, Eq, Hash)]
enum At {
    /// Under a key of a map, as the bytes that say which key it is
    /// ([`Value::identity_key`](crate::Value::identity_key)).
    Key(Vec<u8>),
    /// At an index of a list.
    Index(usize),
}

/// The parts a pattern leaves to its rest or its run.
#[derive(Clone)]
struct Remainder {
    /// The place of the rest or the run.
    place: usize,
    /// The keys a map names, which its rest does not hold.
    named: HashSet<At>,
    /// How many items a list names, after which its run begins.
    skipped: usize,
}

impl Remainder {
    /// Where the part at `at` of the whole stands in the remainder, if it
    /// does.
    fn within(&self, at: &At) -> Option<At> {
        match at {
            At::Key(_) => (!self.named.contains(at)).then(|| at.clone()),
            At::Index(index) => index.checked_sub(self.skipped).map(At::Index),
        }
    }
}

/// The places of a rule's patterns, in classes that stand for one value. A
/// place is an index; a class is named by one of its places.
#[derive(Default)]
struct Places {
    /// The place each stands for, itself for the one that names its class.
    leader: Vec<usize>,
    /// Whether the value of the class is given.
    given: Vec<bool>,
    /// The parts of the class's value that some pattern names.
    parts: Vec<HashMap<At, usize>>,
    /// The rests and runs of the class's patterns.
    remainders: Vec<Vec<Remainder>>,
    /// The place of each variable.
    variables: HashMap<String, usize>,
    /// Each map, and the variables that are its members with no type.
    maps: Vec<(usize, Vec<String>)>,
}

impl Places {
    fn fresh(&mut self) -> usize {
        let place = self.leader.len();
        self.leader.push(place);
        self.given.push(false);
        self.parts.push(HashMap::new());
        self.remainders.push(Vec::new());
        place
    }

    /// The place that names the class of `place`.
    fn class(&mut self, mut place: usize) -> usize {
        while self.leader[place] != place {
            self.leader[place] = self.leader[self.leader[place]];
            place = self.leader[place];
        }
        place
    }

    fn give(&mut self, place: usize) {
        let class = self.class(place);
        self.given[class] = true;
    }

    /// The place of `term`: one for each variable, and one for each
    /// constant, which is given, and for each blank.
    fn term(&mut self, term: &Term<Any>) -> usize {
        if let Some(name) = term.name() {
            if let Some(place) = self.variables.get(name) {
                return *place;
            }
            let place = self.fresh();
            self.variables.insert(name.to_string(), place);
            return place;
        }
        let place = self.fresh();
        self.given[place] = term.is_constant();
        place
    }

    /// The place of `pattern`, with those of its parts.
    fn pattern(&mut self, pattern: &Pattern) -> usize {
        let (place, parts, remainder) = match pattern {
            Pattern::Term(term) => return self.term(term),
            Pattern::Map(map) => {
                let place = self.fresh();
                let mut parts = HashMap::with_capacity(map.entries().len());
                let mut members = Vec::new();
                for (key, part) in map.entries() {
                    if let Pattern::Term(term) = part
                        && term.kind().is_none()
                    {
                        members.extend(term.name().map(String::from));
                    }
                    parts.insert(At::Key(key.identity_key()), self.pattern(part));
                }
                if !members.is_empty() {
                    self.maps.push((place, members));
                }
                (place, parts, map.rest())
            }
            Pattern::List(list) => {
                let place = self.fresh();
                let mut parts = HashMap::with_capacity(list.items().len());
                for (index, part) in list.items().iter().enumerate() {
                    parts.insert(At::Index(index), self.pattern(part));
                }
                (place, parts, list.run())
            }
        };
        if let Some(remainder) = remainder {
            let remainder = Remainder {
                place: self.term(remainder),
                named: parts.keys().cloned().collect(),
                skipped: parts.len(),
            };
            self.remainders[place].push(remainder);
        }
        self.parts[place] = parts;
        place
    }

    /// Put `one` and `other` into one class, and with them the parts both
    /// have.
    fn equal(&mut self, one: usize, other: usize) {
        let mut pending = vec![(one, other)];
        while let Some((one, other)) = pending.pop() {
            let (one, other) = (self.class(one), self.class(other));
            if one == other {
                continue;
            }
            // The parts of the smaller go into the larger, so a chain of
            // equalities moves each part few times.
            let (kept, joined) = if self.parts[one].len() < self.parts[other].len() {
                (other, one)
            } else {
                (one, other)
            };
            self.leader[joined] = kept;
            self.given[kept] |= self.given[joined];
            let remainders = take(&mut self.remainders[joined]);
            self.remainders[kept].extend(remainders);
            for (at, part) in take(&mut self.parts[joined]) {
                match self.parts[kept].get(&at) {
                    Some(facing) => pending.push((*facing, part)),
                    None => {
                        self.parts[kept].insert(at, part);
                    }
                }
            }
        }
    }

    /// Put each part a pattern leaves to its rest or its run into the class
    /// of that part there, and give the parts of what is given, until
    /// neither says anything new.
    ///
    /// It ends: a rest takes a part at the key it has, and a run one at a
    /// lower index, so there are only so many parts to make.
    fn settle(&mut self) {
        loop {
            let mut settled = true;
            for place in 0..self.leader.len() {
                if self.leader[place] != place {
                    continue;
                }
                for remainder in self.remainders[place].clone() {
                    let class = self.class(place);
                    let parts: Vec<(At, usize)> = self.parts[class]
                        .iter()
                        .filter_map(|(at, part)| Some((remainder.within(at)?, *part)))
                        .collect();
                    for (at, part) in parts {
                        let rest = self.class(remainder.place);
                        match self.parts[rest].get(&at).copied() {
                            Some(facing) => {
                                if self.class(facing) != self.class(part) {
                                    self.equal(facing, part);
                                    settled = false;
                                }
                            }
                            None => {
                                self.parts[rest].insert(at, part);
                                settled = false;
                            }
                        }
                    }
                }
                let class = self.class(place);
                if !self.given[class] {
                    continue;
                }
                let mut parts: Vec<usize> = self.parts[class].values().copied().collect();
                parts.extend(self.remainders[class].iter().map(|rest| rest.place));
                for part in parts {
                    let part = self.class(part);
                    if !self.given[part] {
                        self.given[part] = true;
                        settled = false;
                    }
                }
            }
            if settled {
                return;
            }
        }
    }

    /// The members, written with no type, of the maps that are given.
    fn members(mut self) -> HashSet<String> {
        let mut read = HashSet::new();
        for (place, members) in take(&mut self.maps) {
            let class = self.class(place);
            if self.given[class] {
                read.extend(members);
            }
        }
        read
    }
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::*;
    use crate::constraint::equality::Equality;
    use crate::pattern::{ListPattern, MapPattern};
    use crate::{AttributeQuery, Value, the};

    fn var(name: &str) -> Term<Any> {
        Term::var(name)
    }

    fn key(name: &str) -> Value {
        Value::String(name.into())
    }

    fn map(entries: &[(&str, Pattern)]) -> MapPattern {
        MapPattern::new(entries.iter().map(|(name, part)| (key(name), part.clone())))
            .expect("no key twice")
    }

    fn member(name: &str) -> Pattern {
        Pattern::Map(map(&[("y", var(name).into())]))
    }

    fn equal(this: impl Into<Pattern>, is: impl Into<Pattern>) -> Premise {
        Premise::Assert(Proposition::Constraint(Constraint::Equality(
            Equality::between(this, is),
        )))
    }

    /// A premise that gives `name`.
    fn gives(name: &str) -> Premise {
        AttributeQuery::new(
            Term::Constant(the!("p/raw").into()),
            Term::var("t"),
            var(name),
            Term::blank(),
            None,
        )
        .into()
    }

    /// The members read, the same in every rotation and reversal of the
    /// premises.
    fn read(premises: Vec<Premise>) -> Vec<String> {
        let mut answer: Option<HashSet<String>> = None;
        for turn in 0..premises.len() {
            for reversed in [false, true] {
                let mut premises = premises.clone();
                premises.rotate_left(turn);
                if reversed {
                    premises.reverse();
                }
                let read = read_members(&premises);
                assert_eq!(answer.get_or_insert(read.clone()), &read, "{premises:?}");
            }
        }
        let mut read: Vec<String> = answer.unwrap_or_default().into_iter().collect();
        read.sort();
        read
    }

    #[dialog_common::test]
    fn it_reads_what_a_premise_or_a_constant_gives() {
        assert_eq!(read(vec![equal(var("r"), member("y"))]), [""; 0]);
        assert_eq!(read(vec![gives("r"), equal(var("r"), member("y"))]), ["y"]);
        // Written out, the whole or the part.
        let written = Pattern::Term(Term::Constant(key("z")));
        assert_eq!(read(vec![equal(written.clone(), member("y"))]), ["y"]);
        let whole = Pattern::Map(map(&[("a", written)]));
        let parts = Pattern::Map(map(&[("a", member("y"))]));
        assert_eq!(read(vec![equal(whole, parts)]), ["y"]);
    }

    /// A record of given parts is built, and so is one set equal to it.
    #[dialog_common::test]
    fn it_reads_nothing_of_a_record_built_of_what_is_given() {
        assert_eq!(
            read(vec![
                gives("y"),
                equal(var("r"), member("y")),
                equal(var("s"), var("r")),
                equal(var("s"), member("z")),
            ]),
            [""; 0]
        );
    }

    /// What a pattern leaves to its rest stands beside the other pattern's
    /// parts there: a member facing a given rest is read out of it, one
    /// facing a member the pattern names is not.
    #[dialog_common::test]
    fn it_reads_a_member_out_of_a_given_rest() {
        let rest = |entries: &[(&str, Pattern)]| Pattern::Map(map(entries).with_rest(var("rest")));
        let wide = Pattern::Map(map(&[("a", member("y")), ("b", member("z"))]));
        assert_eq!(
            read(vec![
                gives("rest"),
                equal(var("q"), rest(&[("a", var("u").into())])),
                equal(var("q"), wide.clone()),
            ]),
            ["z"]
        );
        assert_eq!(
            read(vec![
                equal(var("q"), rest(&[("a", var("u").into())])),
                equal(var("q"), wide),
            ]),
            [""; 0]
        );
    }

    /// The items after a list pattern's first are its run's, counted from
    /// its end, and a run of itself ends.
    #[dialog_common::test]
    fn it_reads_a_member_out_of_a_given_run() {
        let run = |items: Vec<Pattern>, run: &str| {
            Pattern::List(ListPattern::new(items).with_run(var(run)))
        };
        let wide = Pattern::list([member("x"), member("y"), member("z")]);
        let nested = run(vec![var("v").into()], "tail");
        assert_eq!(
            read(vec![
                gives("tail"),
                equal(var("q"), run(vec![var("u").into()], "middle")),
                equal(var("middle"), nested),
                equal(var("q"), wide.clone()),
            ]),
            ["z"]
        );
        assert_eq!(
            read(vec![
                equal(var("q"), run(vec![var("u").into()], "q")),
                equal(var("q"), wide),
            ]),
            [""; 0]
        );
    }
}
