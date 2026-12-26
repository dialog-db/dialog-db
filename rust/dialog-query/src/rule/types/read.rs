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
//! two maps or lists that are one, their parts at each key or index. A map
//! and its rest hold one part at each key the pattern leaves to the rest, and
//! a list and its run one at each index past the items it names. An item
//! after a run, and what a run of a set takes, have no index to share, and are
//! read where the whole is given.
//!
//! What a premise finds or computes, and what is written out, is given; and
//! with a map or a list that is given, its parts are. A record built of given
//! parts is not itself given. It holds a key for certain, though, where it is
//! built of a given record that does: `{:a "k" ... ?r}` holds each key of
//! `?r`. A member is read where its record holds the key so. The classes are
//! the least that the equalities make, so they are the same in whatever order
//! the premises stand.
//!
//! An equality under an `unless` is asked the same of, so that it holds of the
//! rows the same equality outside one keeps.

use std::collections::{HashMap, HashSet};
use std::mem::take;

use crate::Premise;
use crate::Proposition;
use crate::Requirement;
use crate::Term;
use crate::constraint::Constraint;
use crate::constraint::equality::Equality;
use crate::pattern::Pattern;
use crate::types::Any;

/// The variables that are a member, written with no type, of a record some
/// premise of `premises` reads.
pub(super) fn read_members(premises: &[Premise]) -> HashSet<String> {
    let mut places = places(premises);
    places.settle();
    places.members()
}

/// The variables that are a member, written with no type, of a record that
/// `equality`, under an `unless` beside `premises`, reads: those a premise
/// that says it outside an `unless` would read. What another `unless` says is
/// not asked, as nothing need hold of it.
pub(super) fn read_members_under(premises: &[Premise], equality: &Equality) -> HashSet<String> {
    let mut places = places(premises);
    places.named.clear();
    places.equate(equality);
    places.settle();
    places.members()
}

/// The places of `premises`, with nothing followed yet.
fn places(premises: &[Premise]) -> Places {
    let mut places = Places::default();
    for premise in premises {
        let Premise::Assert(proposition) = premise else {
            continue;
        };
        if let Proposition::Constraint(Constraint::Equality(equality)) = proposition {
            places.equate(equality);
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
    places
}

/// Where a part stands in a map or a list.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum At {
    /// Under a key of a map, by the number the rule's keys have here.
    Key(usize),
    /// At an index of a list.
    Index(usize),
    /// Somewhere in a list or a set, by a number no other part has: after
    /// the run of a list, whose length a rule does not say, or taken by a
    /// run of a set, whose members have no index. It is held where the
    /// whole is given, and stands in no other pattern's place.
    Somewhere(usize),
}

/// A part of the value a class stands for.
#[derive(Clone, Copy)]
struct Part {
    /// The place of the part.
    place: usize,
    /// Whether the value holds the part for certain, as what is given does.
    held: bool,
}

/// A pattern with a rest or a run: the whole's parts it does not name are
/// the remainder's.
struct Spread {
    whole: usize,
    remainder: usize,
    /// The keys a map names, which its rest does not hold.
    named: HashSet<At>,
    /// How many items a list names, after which its run begins.
    skipped: usize,
    /// Whether the run is all that stands after those items. Where more
    /// items stand after the run, one of the list past the first may be
    /// among them, and is not followed into the run.
    last: bool,
}

/// What is left to look at, where something was learnt.
enum Work {
    /// One part of a class, through every spread the class is in.
    Part(usize, At),
    /// One part of a class, through one spread.
    Through(usize, At, usize),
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
    parts: Vec<HashMap<At, Part>>,
    /// The spreads the class is the whole or the remainder of.
    touching: Vec<Vec<usize>>,
    /// Every spread of the rule.
    spreads: Vec<Spread>,
    /// The place of each variable.
    variables: HashMap<String, usize>,
    /// The number of each key, by the bytes that say which key it is
    /// ([`Value::identity_key`](crate::Value::identity_key)).
    keys: HashMap<Vec<u8>, usize>,
    /// How many items the rule's list patterns name in all.
    items: usize,
    /// How many parts stand [`At::Somewhere`].
    somewhere: usize,
    /// Each variable that is a member of a map with no type, with the map
    /// and where it stands there.
    named: Vec<(usize, At, String)>,
    /// How often the rule names each place.
    mentions: Vec<usize>,
    /// What is left to look at, once the whole rule is read.
    pending: Vec<Work>,
    /// How many times a part was followed through a spread.
    #[cfg(test)]
    followed: usize,
}

impl Places {
    fn fresh(&mut self) -> usize {
        let place = self.leader.len();
        self.leader.push(place);
        self.given.push(false);
        self.parts.push(HashMap::new());
        self.touching.push(Vec::new());
        self.mentions.push(0);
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

    /// Say that the value of `place` is given, and with it the parts it has
    /// and what is left of it.
    fn give(&mut self, place: usize) {
        let mut places = vec![place];
        while let Some(place) = places.pop() {
            let class = self.class(place);
            if self.given[class] {
                continue;
            }
            self.given[class] = true;
            for (at, part) in &mut self.parts[class] {
                places.push(part.place);
                if !part.held {
                    part.held = true;
                    self.pending.push(Work::Part(class, *at));
                }
            }
            places.extend(self.left(class));
        }
    }

    /// The remainders of the spreads `class` is the whole of.
    fn left(&mut self, class: usize) -> Vec<usize> {
        let mut left = Vec::new();
        for at in 0..self.touching[class].len() {
            let Spread {
                whole, remainder, ..
            } = self.spreads[self.touching[class][at]];
            if self.class(whole) == class {
                left.push(remainder);
            }
        }
        left
    }

    /// Take the two sides of `equality` for one value.
    fn equate(&mut self, equality: &Equality) {
        let this = self.pattern(&equality.this);
        let is = self.pattern(&equality.is);
        self.equal(this, is);
    }

    /// The place of `term`: one for each variable, and one for each
    /// constant, which is given, and for each blank.
    fn term(&mut self, term: &Term<Any>) -> usize {
        if let Some(name) = term.name() {
            let place = match self.variables.get(name) {
                Some(place) => *place,
                None => {
                    let place = self.fresh();
                    self.variables.insert(name.to_string(), place);
                    place
                }
            };
            self.mentions[place] += 1;
            return place;
        }
        let place = self.fresh();
        self.mentions[place] += 1;
        if term.is_constant() {
            self.give(place);
        }
        place
    }

    /// A place in a whole that no other part stands in.
    fn somewhere(&mut self) -> At {
        self.somewhere += 1;
        At::Somewhere(self.somewhere)
    }

    /// The place of `pattern`, with those of its parts.
    fn pattern(&mut self, pattern: &Pattern) -> usize {
        let (mut skipped, mut last) = (0, true);
        // The terms that hold what a run or a rest takes, whole or in part.
        let mut taken: Vec<&Term<Any>> = Vec::new();
        let (parts, remainder): (Vec<(At, &Pattern)>, _) = match pattern {
            Pattern::Term(term) => return self.term(term),
            Pattern::Map(map) => {
                let mut parts = Vec::with_capacity(map.entries().len());
                for (key, part) in map.entries() {
                    let next = self.keys.len();
                    let key = *self.keys.entry(key.identity_key()).or_insert(next);
                    parts.push((At::Key(key), part));
                }
                (parts, map.rest())
            }
            Pattern::List(list) => {
                skipped = list.items().len();
                last = list.after().is_empty();
                self.items += skipped;
                let mut parts: Vec<_> = list
                    .items()
                    .iter()
                    .enumerate()
                    .map(|(at, part)| (At::Index(at), part))
                    .collect();
                for part in list.after() {
                    parts.push((self.somewhere(), part));
                }
                match list.each() {
                    Some(each) => {
                        taken = each.terms();
                        (parts, None)
                    }
                    None => (parts, list.run()),
                }
            }
            Pattern::Set(set) => {
                // A member written out is a constant, and one of a set that
                // is built is made of what other premises give: neither is
                // read of the set, only what its runs take is.
                for part in set.ones() {
                    self.pattern(part);
                }
                match set.is_built() {
                    true => set.runs().for_each(|run| {
                        self.pattern(run);
                    }),
                    false => taken = set.runs().flat_map(Pattern::terms).collect(),
                }
                (Vec::new(), None)
            }
        };
        let whole = self.fresh();
        for (at, part) in &parts {
            if let (At::Key(_), Pattern::Term(term)) = (at, part)
                && term.kind().is_none()
                && let Some(name) = term.name()
            {
                self.named.push((whole, *at, name.to_string()));
            }
            let place = self.pattern(part);
            self.parts[whole].insert(*at, Part { place, held: false });
        }
        for term in taken {
            let place = self.term(term);
            let at = self.somewhere();
            self.parts[whole].insert(at, Part { place, held: false });
        }
        if let Some(remainder) = remainder {
            let remainder = self.term(remainder);
            self.spreads.push(Spread {
                whole,
                remainder,
                named: parts.iter().map(|(at, _)| *at).collect(),
                skipped,
                last,
            });
        }
        whole
    }

    /// Put `one` and `other` into one class, and with them the parts both
    /// have. What one of them has is followed through the spreads the other
    /// is in alone: it was followed through its own already, or is to be.
    fn equal(&mut self, one: usize, other: usize) {
        let mut pairs = vec![(one, other)];
        while let Some((one, other)) = pairs.pop() {
            let (one, other) = (self.class(one), self.class(other));
            if one == other {
                continue;
            }
            if self.given[one] != self.given[other] {
                // This joins no classes, so both still name theirs.
                self.give(one);
                self.give(other);
            }
            // The parts of the smaller go into the larger, so a chain of
            // equalities moves each part few times.
            let (kept, joined) = if self.parts[one].len() < self.parts[other].len() {
                (other, one)
            } else {
                (one, other)
            };
            self.leader[joined] = kept;
            let parts = take(&mut self.parts[joined]);
            let touching = take(&mut self.touching[joined]);
            for at in self.parts[kept].keys() {
                let through = touching.iter().map(|to| Work::Through(kept, *at, *to));
                self.pending.extend(through);
            }
            for at in parts.keys() {
                let through = self.touching[kept].iter();
                let through = through.map(|to| Work::Through(kept, *at, *to));
                self.pending.extend(through);
            }
            self.touching[kept].extend(touching);
            for (at, part) in parts {
                let Some(facing) = self.parts[kept].get_mut(&at) else {
                    self.parts[kept].insert(at, part);
                    continue;
                };
                if facing.held != part.held {
                    facing.held = true;
                    self.pending.push(Work::Part(kept, at));
                }
                pairs.push((facing.place, part.place));
            }
        }
    }

    /// Say that the value of `place` has `part` at `at`.
    fn share(&mut self, place: usize, at: At, part: Part) {
        let class = self.class(place);
        let part = Part {
            held: part.held || self.given[class],
            ..part
        };
        if self.given[class] {
            self.give(part.place);
        }
        let Some(facing) = self.parts[class].get_mut(&at) else {
            self.parts[class].insert(at, part);
            self.pending.push(Work::Part(class, at));
            return;
        };
        let place = facing.place;
        if part.held && !facing.held {
            facing.held = true;
            self.pending.push(Work::Part(class, at));
        }
        self.equal(place, part.place);
    }

    /// Follow what is known to all that comes of it.
    ///
    /// It ends, since there are only so many parts to make: a rest and its
    /// whole have a part at one key, and the index of an item is kept below
    /// the number of items the rule names. No item stands further on than
    /// that: it is moved by what each pattern between it and the list skips,
    /// and a list that is reached twice, at two indexes, is no list at all.
    ///
    /// Each part is followed through each spread of its class once when the
    /// two meet, and once more if the part is found to be held.
    fn settle(&mut self) {
        for spread in 0..self.spreads.len() {
            let Spread {
                whole, remainder, ..
            } = self.spreads[spread];
            // What nothing else names says nothing of the whole.
            if self.mentions[remainder] == 1 {
                continue;
            }
            for place in [whole, remainder] {
                let class = self.class(place);
                self.touching[class].push(spread);
            }
        }
        for place in 0..self.leader.len() {
            if self.leader[place] != place {
                continue;
            }
            if take(&mut self.given[place]) {
                self.give(place);
            }
            let parts = self.parts[place].keys();
            self.pending.extend(parts.map(|at| Work::Part(place, *at)));
        }
        while let Some(work) = self.pending.pop() {
            match work {
                Work::Part(place, at) => {
                    let class = self.class(place);
                    for spread in self.touching[class].clone() {
                        self.follow(class, at, spread);
                    }
                }
                Work::Through(place, at, spread) => self.follow(place, at, spread),
            }
        }
    }

    /// Follow the part at `at` of the value of `place` through `spread`: it
    /// stands in what is spread into the value, and in what the value is
    /// spread into.
    fn follow(&mut self, place: usize, at: At, spread: usize) {
        #[cfg(test)]
        {
            self.followed += 1;
        }
        let class = self.class(place);
        let Some(part) = self.parts[class].get(&at).copied() else {
            return;
        };
        let Spread {
            whole,
            remainder,
            ref named,
            skipped,
            last,
        } = self.spreads[spread];
        let (within, around) = match at {
            At::Key(_) if named.contains(&at) => (None, None),
            At::Key(_) => (Some(at), Some(at)),
            At::Index(index) => (
                index.checked_sub(skipped).filter(|_| last).map(At::Index),
                Some(index + skipped)
                    .filter(|index| *index < self.items)
                    .map(At::Index),
            ),
            At::Somewhere(_) => (None, None),
        };
        if let Some(within) = within
            && self.class(whole) == class
        {
            self.share(remainder, within, part);
        }
        // Asked again, as sharing a part may join classes.
        let class = self.class(class);
        if let Some(around) = around
            && self.class(remainder) == class
        {
            self.share(whole, around, part);
        }
    }

    /// The members, written with no type, that their record holds for
    /// certain.
    fn members(mut self) -> HashSet<String> {
        let mut read = HashSet::new();
        for (place, at, name) in take(&mut self.named) {
            let class = self.class(place);
            if self.parts[class].get(&at).is_some_and(|part| part.held) {
                read.insert(name);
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
    use crate::pattern::{ListPattern, MapPattern, SetPart, SetPattern};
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

    /// An equality under an `unless` reads what it would outside one, and
    /// says nothing of what the premises beside it read.
    #[dialog_common::test]
    fn it_reads_under_an_unless_what_the_equality_would_outside_it() {
        let under = |premises: &[Premise], tie: Equality| {
            let mut read: Vec<_> = read_members_under(premises, &tie).into_iter().collect();
            read.sort();
            read
        };
        let tie = || Equality::between(var("r"), member("y"));
        assert_eq!(under(&[gives("r"), gives("y")], tie()), ["y"]);
        // Built, there as here.
        let built = [gives("y"), equal(var("r"), member("y"))];
        assert_eq!(under(&built, tie()), [""; 0]);
        // A member of a record read beside it is that premise's to say.
        let beside = [gives("r"), equal(var("r"), member("z"))];
        assert_eq!(under(&beside, tie()), ["y"]);
        assert_eq!(under(&beside, Equality::new(var("r"), var("s"))), [""; 0]);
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

    /// A given record spread into another is held there: what is read back
    /// out of the whole, or out of what another pattern leaves of it, has the
    /// member. A key written beside the spread is held only where the given
    /// record has to be what holds it.
    #[dialog_common::test]
    fn it_reads_a_member_of_a_record_spread_into_another() {
        let spread = |name: &str, rest: &str| {
            Pattern::Map(map(&[(name, var("k").into())]).with_rest(var(rest)))
        };
        let flat = Pattern::Map(map(&[("k", var("w").into()), ("y", var("y").into())]));
        assert_eq!(
            read(vec![gives("r"), equal(spread("k", "r"), flat.clone())]),
            ["y"]
        );
        assert_eq!(read(vec![equal(spread("k", "r"), flat)]), [""; 0]);
        for (other, expected) in [("k", &["y"][..]), ("l", &["k", "y"])] {
            let premises = vec![
                equal(var("q"), spread("k", "r")),
                equal(var("q"), spread(other, "s")),
                equal(var("s"), member("y")),
            ];
            assert_eq!(read(premises.clone()), [""; 0]);
            let given = [vec![gives("r")], premises].concat();
            assert_eq!(read(given), expected, "{other}");
        }
    }

    /// The items of a run are the list's, past those its pattern names, and
    /// so another run's.
    #[dialog_common::test]
    fn it_reads_a_member_of_a_record_in_a_run() {
        let run = |items: &[&str], run: &str| {
            let items: Vec<Pattern> = items.iter().map(|name| var(name).into()).collect();
            Pattern::List(ListPattern::new(items).with_run(var(run)))
        };
        let premises = |inner: Pattern| {
            vec![
                gives("r"),
                equal(var("m"), Pattern::list([var("u"), var("r")])),
                equal(var("q"), run(&["a"], "m")),
                equal(var("q"), run(&["b", "c"], "n")),
                equal(var("n"), Pattern::list([inner])),
            ]
        };
        assert_eq!(read(premises(member("y"))), ["y"]);
        let mut built = premises(member("y"));
        built.remove(0);
        assert_eq!(read(built), [""; 0]);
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

    /// A record that is the last item of a list after a run is read where the
    /// list is given, and built where it is not. An item past the run of one
    /// list says nothing of what the run of another holds there, as either may
    /// stand after the run. A record in the set of what its parts are is built,
    /// though the set is given, and one a run of a set gives is read.
    #[dialog_common::test]
    fn it_reads_a_member_of_a_record_with_no_index() {
        let built = Pattern::Set(SetPattern::of([SetPart::one(member("y"))]));
        assert_eq!(read(vec![gives("q"), equal(var("q"), built)]), [""; 0]);
        let parted = Pattern::Set(
            SetPattern::new([SetPart::run(var("taken"))]).expect("a set of its members"),
        );
        assert_eq!(
            read(vec![
                gives("q"),
                equal(var("q"), parted),
                equal(var("taken"), member("y")),
            ]),
            ["y"]
        );

        let ends = |run: &str, last: Pattern| {
            Pattern::List(
                ListPattern::new([var("first").into()])
                    .with_run(var(run))
                    .with_after([last]),
            )
        };
        assert_eq!(
            read(vec![
                gives("q"),
                equal(var("q"), ends("between", member("y")))
            ]),
            ["y"]
        );
        assert_eq!(
            read(vec![equal(var("q"), ends("between", member("y")))]),
            [""; 0]
        );
        assert_eq!(
            read(vec![
                gives("between"),
                equal(var("q"), ends("between", var("last").into())),
                equal(var("q"), Pattern::list([var("a").into(), member("y")])),
            ]),
            [""; 0]
        );
    }

    /// The bodies a rule's pattern may be written against one variable in:
    /// each takes keys of its own, and leaves the rest to one nothing else
    /// names, to one another pattern takes apart, or to the next pattern.
    fn bodies(patterns: usize) -> [Vec<Premise>; 3] {
        let taking = |of: &str, at: usize, rest: &str| {
            let entries = [(key(&format!("k{at}")), var(&format!("v{at}")).into())];
            let taken = MapPattern::new(entries).expect("no key twice");
            equal(var(of), taken.with_rest(var(rest)))
        };
        let mut alone = vec![gives("q")];
        let mut parted = vec![gives("q")];
        let mut chained = vec![gives("r0")];
        for at in 0..patterns {
            alone.push(taking("q", at, &format!("r{at}")));
            parted.push(taking("q", at, &format!("r{at}")));
            parted.push(taking(&format!("r{at}"), patterns + at, &format!("s{at}")));
            chained.push(taking(&format!("r{at}"), at, &format!("r{}", at + 1)));
        }
        [alone, parted, chained]
    }

    /// How often a part is followed through a spread grows as the parts the
    /// body makes do, whatever a peer writes: not at all where nothing names a
    /// rest, and four times as often for twice the patterns where each rest
    /// holds the keys of all the others.
    #[dialog_common::test]
    fn it_follows_each_part_through_each_spread_a_few_times() {
        let followed = |patterns| {
            bodies(patterns).map(|premises| {
                let mut places = places(&premises);
                places.settle();
                let followed = places.followed;
                assert!(places.members().contains("v0"));
                followed
            })
        };
        let [alone, parted, chained] = followed(40);
        let [twice_alone, twice_parted, twice_chained] = followed(80);
        assert_eq!((alone, twice_alone), (0, 0));
        assert!(parted <= 20 * 40 * 40, "{parted}");
        assert!(chained <= 20 * 40 * 40, "{chained}");
        assert!(twice_parted <= 5 * parted, "{parted}, then {twice_parted}");
        assert!(
            twice_chained <= 5 * chained,
            "{chained}, then {twice_chained}"
        );
    }
}
