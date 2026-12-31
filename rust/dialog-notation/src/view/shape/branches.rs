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
//! the way between two things the value names. So in
//!
//! ```clj
//! (rule (deduce (?tab :tab/left {:shop ?name :left (count ?item)}))
//!   (?tab :tab/shop ?shop) (?shop :shop/name ?name) (?shop :shop/item* ?item))
//! ```
//!
//! the tab's shop and its name have to be there, and the items need not.
//!
//! Each gather has a branch of its own. What forks off before the gathered
//! thing and leads to another one is the other's: a project with items and no
//! members has its items counted.

use std::collections::{BTreeMap, BTreeSet};

use super::{Part, above};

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

/// A part's gathers: each a branch, with what it shows that the part does not.
struct Branch {
    part: usize,
    shows: Names,
}

impl Branches<'_> {
    /// Move each premise that only a gather of a part needs from the part to
    /// that gather. `given` holds what each of `parts` reads, `named` what each
    /// names plainly, and `branches` says whether a part may be empty with the
    /// one it stands in there all the same.
    pub fn give_out(
        &self,
        parts: &[Part],
        named: &[Names],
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
                    let mut shows: Names = under.flat_map(|part| named[part].clone()).collect();
                    shows.retain(|name| !root.contains(name));
                    if shows.is_empty() {
                        shows = self.names(&given[part]);
                        shows.retain(|name| !root.contains(name));
                    }
                    Branch { part, shows }
                })
                .collect();
            if held.is_empty() {
                continue;
            }
            let mut all = given[at].clone();
            for part in (at + 1..parts.len()).filter(inside) {
                all.extend(&given[part]);
            }
            let shows: Vec<Names> = held.iter().map(|held| held.shows.clone()).collect();
            let (moved, reads) = self.apart(&given[at], &all, &root, &shows);
            given[at].retain(|premise| !moved.contains(premise));
            // One on the way between two it names has to hold, though only
            // what it gathers was given it.
            let above = (0..at).filter(|part| above(parts, *part, at));
            let known: Premises = above.flat_map(|part| given[part].clone()).collect();
            optional.extend(known);
            let between = all.iter().filter(|premise| {
                !optional.contains(premise) && self.is_between(**premise, &all, &root, &root)
            });
            given[at].extend(between);
            for (branch, read) in held.iter().zip(&reads) {
                // What another one reads and this one does not is the other's.
                given[branch.part].retain(|premise| {
                    read.contains(premise) || !reads.iter().any(|read| read.contains(premise))
                });
                given[branch.part].extend(moved.intersection(read));
            }
        }
    }

    /// Which of `from` need not hold for what names `root`, and which of `all`
    /// each of the gathers reads that show `shows`.
    pub fn apart(
        &self,
        from: &Premises,
        all: &Premises,
        root: &Names,
        shows: &[Names],
    ) -> (Premises, Vec<Premises>) {
        let gathered: Names = shows.iter().flatten().cloned().collect();
        let moves = |premise: &usize| {
            let (_, names) = self.piece(*premise, all, root);
            !names.is_disjoint(&gathered) && !self.is_between(*premise, all, root, root)
        };
        let mut moved: Premises = from.iter().copied().filter(moves).collect();
        let read = |shows| self.read_by(shows, all, root, &gathered);
        let reads: Vec<Premises> = shows.iter().map(read).collect();
        // None is dropped, whatever leads to it.
        moved.retain(|premise| reads.iter().any(|read| read.contains(premise)));
        (moved, reads)
    }

    /// The premises among `all` the gather that shows `shows` reads.
    fn read_by(&self, shows: &Names, all: &Premises, root: &Names, gathered: &Names) -> Premises {
        let mut read = Premises::new();
        // What it goes through from what is named to what it shows.
        let ends: Names = root.union(shows).cloned().collect();
        for premise in all {
            if self.is_between(*premise, all, root, &ends) {
                read.insert(*premise);
            }
        }
        let mut stops = self.names(&read);
        stops.extend(ends);
        let others: Names = gathered.difference(shows).cloned().collect();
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
            // One that hangs on what it shows says something of that.
            let hangs = piece.iter().any(|premise| {
                let mut names = self.read[*premise].iter();
                names.any(|name| shows.contains(name))
            });
            if hangs || names.is_disjoint(&others) {
                read.extend(piece);
            }
        }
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

    /// Whether `premise` is on a way between two of `ends`, one at least of
    /// `root`, that goes through none of them: no one thing stands between it
    /// and all of them.
    fn is_between(&self, premise: usize, all: &Premises, root: &Names, ends: &Names) -> bool {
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
        ends: &Names,
        without: Option<&Stop>,
    ) -> Option<Vec<Stop>> {
        let mut came: BTreeMap<Stop, Stop> = BTreeMap::new();
        let start = Stop::Premise(premise);
        let mut edge = vec![start.clone()];
        while !edge.is_empty() {
            let mut next = Vec::new();
            for stop in edge {
                for beside in self.beside(&stop, all) {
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

    fn beside(&self, stop: &Stop, all: &Premises) -> Vec<Stop> {
        match stop {
            Stop::Premise(at) => self.read[*at].iter().cloned().map(Stop::Name).collect(),
            Stop::Name(name) => all
                .iter()
                .filter(|at| self.binds[**at] && self.read[**at].contains(name))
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

/// What a way goes through.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Stop {
    Name(String),
    Premise(usize),
}
