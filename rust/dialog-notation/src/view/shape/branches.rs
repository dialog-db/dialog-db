//! What has to hold for a value to be there, and what may find nothing.
//!
//! What a count, a set or a list is made of is a branch of what the value
//! names beside it. The branch may be empty: the count is `0`, and the set and
//! the list have nothing in them. Everything else has to hold, and says which
//! values there are.
//!
//! Which premises are the branch follows from the variables alone. Premises
//! that share a variable the value does not name hang together. Where such a
//! group leads to what is gathered, it is the branch, but for the premises on
//! the way between two things the value names that nothing else ties. So in
//!
//! ```clj
//! (rule (deduce (?tab :tab/left {:shop ?name :left (count ?item)}))
//!   (?tab :tab/shop ?shop) (?shop :shop/name ?name) (?shop :shop/item* ?item))
//! ```
//!
//! the tab's shop and its name have to be there, and the items need not. Two
//! that something else ties already are one end of a way, not two: that each is
//! there is said, and what else leads from one to the other is the branch's.
//! What stands on a way that has to hold is there, whether or not it is named:
//! what is said of the tab's shop, and leads to no item, has to hold as well.
//!
//! Each gather has a branch of its own. What forks off before the gathered
//! thing and leads to another one is the other's: a project with items and no
//! members has its items counted.

use std::collections::{BTreeMap, BTreeSet};

use dialog_corpus::Value;

use super::{Part, above};
use crate::primitive::OPTIONAL;
use crate::syntax::Syntax;

/// Premises, by their place among the rule's.
pub(crate) type Premises = BTreeSet<usize>;

pub(crate) type Names = BTreeSet<String>;

/// The premises of a rule, each with the variables it names.
pub(crate) struct Branches<'a> {
    /// What each premise names.
    pub read: &'a [Vec<String>],
    /// Whether each gives what it names a value: `unless` and a comparison say
    /// something of what others give.
    pub binds: &'a [bool],
}

/// `premise` as the line that says which `free` there are, without what it says
/// of anything else. A read that holds of an entity with no value too,
/// `(option ?x)`, says of none that it is there.
pub(crate) fn rooting(premise: &Syntax, free: &str) -> Syntax {
    let mut others = Vec::new();
    premise.variables(&mut others);
    others.retain(|name| name != free);
    let blank = others.into_iter().map(|name| (name, Syntax::Blank));
    let there = |part: &Syntax| match part {
        // As a read is written, and as the engine has it.
        Syntax::Application(wrapper, held)
            if matches!(&**wrapper, Syntax::Constant(Value::Entity(label))
                if label.as_str().strip_suffix(':') == Some(OPTIONAL)) =>
        {
            held.items.first().cloned()
        }
        _ => crate::phase::option(part).cloned(),
    };
    let premise = crate::phase::answer::changed(premise, &mut |part| there(part));
    crate::pattern::replaced(&premise, &blank.collect())
}

/// A part's gathers: each a branch, with what it shows that the part does not.
struct Branch {
    part: usize,
    shows: Names,
    /// What its own rows are of, and what those inside show.
    says: Names,
}

impl Branches<'_> {
    /// Move each premise that only a gather of a part needs from the part to
    /// that gather. `given` holds what each of `parts` reads, `named` what each
    /// names plainly or its rows are of, `shown` what any row shows or is the
    /// entry of, and `branches` says whether a part may
    /// be empty with the one it stands in there all the same.
    pub fn give_out(
        &self,
        parts: &[Part],
        named: &[Names],
        shown: &Names,
        branches: &dyn Fn(usize) -> bool,
        given: &mut [Premises],
    ) {
        // A part stands before those inside it.
        for at in 0..parts.len() {
            let inside = |part: &usize| *part != at && above(parts, at, *part);
            let mut root: Names = (0..parts.len())
                .filter(|part| *part != at && above(parts, *part, at))
                .flat_map(|part| {
                    self.names(&given[part])
                        .into_iter()
                        .chain(named[part].clone())
                })
                .collect();
            root.extend(named[at].iter().cloned());
            let direct = (at + 1..parts.len()).filter(inside);
            // An element that may be left out is no branch: what it shows is the
            // part's. What it reads for that alone may still be missing.
            let mut held = Vec::new();
            let mut optional = Premises::new();
            for part in direct {
                let within = (at + 1..part).filter(|other| above(parts, *other, part));
                if within.clone().any(|other| held.contains(&other)) {
                    continue;
                }
                match branches(part) {
                    true => held.push(part),
                    false => {
                        root.extend(named[part].iter().cloned());
                        optional.extend(&given[part]);
                    }
                }
            }
            let held: Vec<Branch> = held
                .into_iter()
                .map(|part| {
                    let under = (part..parts.len())
                        .filter(|other| *other == part || above(parts, part, *other));
                    let mut shows = named[part].clone();
                    let mut says = named[part].clone();
                    for inner in under {
                        shows.extend(named[inner].iter().cloned());
                        says.extend(named[inner].intersection(shown).cloned());
                    }
                    shows.retain(|name| !root.contains(name));
                    if shows.is_empty() {
                        shows = self.names(&given[part]);
                        shows.retain(|name| !root.contains(name));
                    }
                    says.retain(|name| shows.contains(name));
                    if says.is_empty() {
                        says = shows.clone();
                    }
                    Branch { part, shows, says }
                })
                .collect();
            if held.is_empty() {
                continue;
            }
            let mut all = given[at].clone();
            for part in (at + 1..parts.len()).filter(inside) {
                all.extend(&given[part]);
            }
            let mut shows: Vec<Names> = held.iter().map(|held| held.shows.clone()).collect();
            let outer = (0..at).filter(|part| above(parts, *part, at));
            let known: Premises = outer.flat_map(|part| given[part].clone()).collect();
            // What a list's rows are of and do not show is no part of the list
            // where it has to be there anyway: whose entries they are.
            let written = |shows: &Names| -> Names {
                let written: Names = shows.intersection(shown).cloned().collect();
                if written.is_empty() {
                    return shows.clone();
                }
                written
            };
            let written: Vec<Names> = shows.iter().map(written).collect();
            let there = self.names(&self.holding(&all, &known, &root, &written).0);
            for (shows, written) in shows.iter_mut().zip(&written) {
                shows.retain(|name| written.contains(name) || !there.contains(name));
            }
            let says: Vec<Names> = held.iter().map(|held| held.says.clone()).collect();
            let (moved, reads) = self.apart(&given[at], &all, &known, &root, &shows, &says);
            given[at].retain(|premise| !moved.contains(premise));
            // One on the way between two it names has to hold, though only
            // what it gathers was given it.
            let (holds, ends) = self.holding(&all, &known, &root, &shows);
            optional.extend(known);
            let between = all.iter().filter(|premise| {
                !optional.contains(premise)
                    && (holds.contains(premise) || self.is_between(**premise, &all, &ends, &ends))
            });
            given[at].extend(between);
            for (branch, read) in held.iter().zip(&reads) {
                // What another one reads and this one does not is the other's.
                let within =
                    |part: &usize| *part == branch.part || above(parts, branch.part, *part);
                for part in (branch.part..parts.len()).filter(within) {
                    given[part].retain(|premise| {
                        read.contains(premise) || !reads.iter().any(|read| read.contains(premise))
                    });
                }
                given[branch.part].extend(moved.intersection(read));
            }
        }
    }

    /// Which of `from` need not hold for what names `root`, and which of `all`
    /// each of the gathers reads that show `shows`, and `says` what their
    /// rows are of. `known` hold beside them.
    pub fn apart(
        &self,
        from: &Premises,
        all: &Premises,
        known: &Premises,
        root: &Names,
        shows: &[Names],
        says: &[Names],
    ) -> (Premises, Vec<Premises>) {
        let gathered: Names = shows.iter().flatten().cloned().collect();
        let (holds, ends) = self.holding(all, known, root, shows);
        let moves = |premise: &usize| {
            let (_, names) = self.piece(*premise, all, root);
            !names.is_disjoint(&gathered)
                && !holds.contains(premise)
                && !self.is_between(*premise, all, &ends, &ends)
        };
        let mut moved: Premises = from.iter().copied().filter(moves).collect();
        let reads: Vec<Premises> = shows
            .iter()
            .zip(says)
            .map(|shows| self.read_by(shows, all, root, &holds, &ends, &gathered))
            .collect();
        // None is dropped, whatever leads to it.
        moved.retain(|premise| reads.iter().any(|read| read.contains(premise)));
        (moved, reads)
    }

    /// The premises among `all` the gather that shows `shows` reads, whose rows
    /// are of `says`.
    /// `named` are the names of `root` as ends: another way between two that are
    /// one is not this gather's for being that, nor one between two things that
    /// `holds` has there already.
    fn read_by(
        &self,
        (shows, says): (&Names, &Names),
        all: &Premises,
        root: &Names,
        holds: &Premises,
        named: &Ends,
        gathered: &Names,
    ) -> Premises {
        let mut read = Premises::new();
        // What it goes through from what is named to what it shows.
        let ends: Names = root.union(shows).cloned().collect();
        let to = named.and(shows);
        for premise in all {
            if self.is_between(*premise, all, named, &to) {
                read.insert(*premise);
            }
        }
        let mut stops = self.names(&read);
        stops.extend(ends);
        // What stands on the way is this one's too, though another one shows it:
        // what is said of nothing else holds here as well.
        let mut others: Names = gathered.difference(shows).cloned().collect();
        others.retain(|name| !stops.contains(name));
        let of_it = {
            let start = all.iter().filter(|premise| {
                let mut names = self.read[**premise].iter();
                names.any(|name| shows.contains(name))
            });
            let mut found = Premises::new();
            for premise in start {
                found.extend(self.piece(*premise, all, root).0);
            }
            found
        };
        for premise in all {
            if !of_it.contains(premise) || read.contains(premise) {
                continue;
            }
            let (piece, names) = self.piece(*premise, all, &stops);
            // One that hangs on what it shows says something of that. Whose
            // entries the rows inside are, and none says, is only on the way.
            let hangs = piece.iter().any(|premise| {
                let mut names = self.read[*premise].iter();
                names.any(|name| says.contains(name))
            });
            if hangs || names.is_disjoint(&others) {
                read.extend(piece);
            }
        }
        let mut there: Names = self.names(holds).union(root).cloned().collect();
        there.retain(|name| !shows.contains(name));
        let leads = |at: &usize| !self.piece(*at, all, &there).1.is_disjoint(shows);
        read.retain(|at| holds.contains(at) || leads(at));
        read
    }

    /// The premises among `all` that hang together with `premise` by a variable
    /// that is none of `cut`, and what they name.
    pub fn piece(&self, premise: usize, all: &Premises, cut: &Names) -> (Premises, Names) {
        let mut piece = Premises::from([premise]);
        let mut names: Names = self.read[premise].iter().cloned().collect();
        loop {
            let hangs = |other: &&usize| {
                let mut read = self.read[**other].iter();
                !piece.contains(*other)
                    && read.any(|name| names.contains(name) && !cut.contains(name))
            };
            let more: Premises = all.iter().filter(hangs).copied().collect();
            if more.is_empty() {
                return (piece, names);
            }
            names.extend(self.names(&more));
            piece.extend(more);
        }
    }

    /// Which of `all` have to hold whatever `shows` shows, `known` beside them,
    /// and the names of `root` as the ends that leaves: those are one that hang
    /// together by what holds.
    fn holding(
        &self,
        all: &Premises,
        known: &Premises,
        root: &Names,
        shows: &[Names],
    ) -> (Premises, Ends) {
        let gathered: Names = shows.iter().flatten().cloned().collect();
        // What leads to nothing that is gathered from what is there.
        let apart = |there: &Names| -> Premises {
            let leads = |at: &usize| !self.piece(*at, all, there).1.is_disjoint(&gathered);
            all.iter().copied().filter(|at| !leads(at)).collect()
        };
        let mut holds = apart(root);
        holds.extend(known);
        // A way that needs nothing gathered ties the two, and another one that
        // does is not asked: at best none of what leads there alone, then as
        // little of that as ties them, else none of the gathered things.
        let mut avoided = self.stands_for(&gathered, all, root);
        loop {
            holds.extend(self.ways(all, &holds, root, &avoided));
            let spared = avoided.difference(&gathered).filter(|name| {
                let mut without = avoided.clone();
                without.remove(*name);
                !self.ways(all, &holds, root, &without).is_empty()
            });
            let spared: Names = spared.cloned().collect();
            if spared.is_empty() {
                break;
            }
            avoided.retain(|name| !spared.contains(name));
        }
        holds.extend(self.ways(all, &holds, root, &gathered));
        // Of what does go through a gathered thing, one that names two itself
        // ties them.
        let ends = Ends::of(root, self.tied(&holds));
        let direct = |at: &&usize| {
            let named = self.read[**at].iter().filter(|name| ends.contains(name));
            let named: Names = named.map(|name| ends.end(name)).collect();
            self.binds[**at] && named.len() > 1
        };
        holds.extend(all.iter().filter(direct));
        // What those find is there, and what is said of it holds as well.
        loop {
            let mut there = self.names(&holds);
            there.extend(root.iter().cloned());
            let before = holds.len();
            holds.extend(apart(&there));
            // One that names nothing else says something of two that are there,
            // though a gather shows one of them too.
            let within = |at: &&usize| self.read[**at].iter().all(|name| there.contains(name));
            holds.extend(all.iter().filter(within));
            if holds.len() == before {
                break;
            }
        }
        let ends = Ends::of(root, self.tied(&holds));
        holds.retain(|at| all.contains(at));
        (holds, ends)
    }

    /// Which of `all` tie two of `root` that `holds` does not, by ways that go
    /// through none of `avoided`.
    fn ways(&self, all: &Premises, holds: &Premises, root: &Names, avoided: &Names) -> Premises {
        let ends = Ends::of(root, self.tied(holds));
        let without = |at: &usize| !self.read[*at].iter().any(|name| avoided.contains(name));
        let without: Premises = all.iter().copied().filter(without).collect();
        let between = |at: &&usize| self.is_between(**at, &without, &ends, &ends);
        without.iter().filter(between).copied().collect()
    }

    /// `gathered`, with each thing that all ways from one to `root` go through:
    /// whose name a name is.
    fn stands_for(&self, gathered: &Names, all: &Premises, root: &Names) -> Names {
        let mut stands: Names = gathered.difference(root).cloned().collect();
        let held = stands.clone();
        let through = |thing: &String, one: &String| {
            let mut cut = root.clone();
            cut.insert(thing.clone());
            let mut of_it = all.iter().filter(|at| self.read[**at].contains(one));
            of_it.all(|at| self.piece(*at, all, &cut).1.is_disjoint(root))
        };
        for thing in self.names(all) {
            let lies = |one: &String| *one != thing && through(&thing, one);
            if !root.contains(&thing) && held.iter().any(lies) {
                stands.insert(thing);
            }
        }
        stands
    }

    /// The names that hang together by `holds`, each group of them.
    fn tied(&self, holds: &Premises) -> Vec<Names> {
        let mut left: Premises = holds.iter().copied().filter(|at| self.binds[*at]).collect();
        let mut tied = Vec::new();
        while let Some(first) = left.first().copied() {
            let (piece, names) = self.piece(first, &left, &Names::new());
            left.retain(|premise| !piece.contains(premise));
            tied.push(names);
        }
        tied
    }

    /// Whether `premise` is on a way between two of `ends`, one at least of
    /// `root`, that goes through none of them: no one thing stands between it
    /// and all of them.
    fn is_between(&self, premise: usize, all: &Premises, root: &Ends, ends: &Ends) -> bool {
        if !self.binds[premise] {
            return false;
        }
        let Some(way) = self.way(premise, all, ends, None) else {
            return false;
        };
        let two = way
            .iter()
            .all(|on| self.way(premise, all, ends, Some(on)).is_some());
        two && self.way(premise, all, root, None).is_some()
    }

    /// The way from `premise` to the nearest of `ends`, but `without`.
    fn way(
        &self,
        premise: usize,
        all: &Premises,
        ends: &Ends,
        without: Option<&Stop>,
    ) -> Option<Vec<Stop>> {
        let mut came: BTreeMap<Stop, Stop> = BTreeMap::new();
        let start = Stop::Premise(premise);
        let mut edge = vec![start.clone()];
        while !edge.is_empty() {
            let mut next = Vec::new();
            for stop in edge {
                for beside in self.beside(&stop, all, ends) {
                    if beside == start || without == Some(&beside) || came.contains_key(&beside) {
                        continue;
                    }
                    came.insert(beside.clone(), stop.clone());
                    if matches!(&beside, Stop::Name(name) if ends.contains(name)) {
                        let mut way = vec![beside];
                        while let Some(before) = way.last().and_then(|last| came.get(last)) {
                            if *before == start {
                                break;
                            }
                            way.push(before.clone());
                        }
                        return Some(way);
                    }
                    next.push(beside);
                }
            }
            edge = next;
        }
        None
    }

    fn beside(&self, stop: &Stop, all: &Premises, ends: &Ends) -> Vec<Stop> {
        match stop {
            Stop::Premise(at) => {
                let names = self.read[*at].iter();
                names.map(|name| Stop::Name(ends.end(name))).collect()
            }
            Stop::Name(name) => all
                .iter()
                .filter(|at| {
                    let mut names = self.read[**at].iter();
                    self.binds[**at] && names.any(|held| ends.end(held) == *name)
                })
                .map(|at| Stop::Premise(*at))
                .collect(),
        }
    }

    /// What `premises` name.
    fn names(&self, premises: &Premises) -> Names {
        let names = premises.iter().flat_map(|premise| &self.read[*premise]);
        names.cloned().collect()
    }
}

/// The names a way ends at, each by the first of those tied to it: they are one
/// end.
struct Ends(BTreeMap<String, String>);

impl Ends {
    fn of(names: &Names, tied: Vec<Names>) -> Self {
        let first = |name: &String| {
            let group = tied.iter().find(|group| group.contains(name));
            let first = group.and_then(|group| group.intersection(names).next());
            (name.clone(), first.unwrap_or(name).clone())
        };
        Self(names.iter().map(first).collect())
    }

    /// These and each of `names`.
    fn and(&self, names: &Names) -> Self {
        let mut all = self.0.clone();
        for name in names {
            all.entry(name.clone()).or_insert_with(|| name.clone());
        }
        Self(all)
    }

    fn contains(&self, name: &String) -> bool {
        self.0.contains_key(name)
    }

    /// `name`, or the end it is.
    fn end(&self, name: &String) -> String {
        self.0.get(name).unwrap_or(name).clone()
    }
}

/// What a way goes through.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Stop {
    Name(String),
    Premise(usize),
}
