//! Which premises each part of a shape reads, and what tells its rows
//! apart (`design/views/differential-subscriptions.md`, §2 and §3.1).
//!
//! The premises are ways between variables. What a part's row shows, with
//! what holds a shown value, are the ends its ways lead to; the ways begin
//! at the rows above it. A part reads the premises on its own ways, and the
//! conditions that hang on them. What only leads on to something that
//! another part shows is that part's. A variable that is on a way and is
//! no end of one is asked for and tells no rows apart: there is one. So
//! nothing here depends on the order of the premises or on the names of
//! variables.

use std::collections::{BTreeMap, BTreeSet};

use super::{Part, above, determined, entry, is_entity, names, reach, read_parts};
use crate::Syntax;

/// What a part reads, and what tells its rows apart.
#[derive(Clone, Debug, Default)]
pub(super) struct Reads {
    /// The premises, by their place among the rule's, that no part above
    /// it reads.
    pub premises: BTreeSet<usize>,
    /// The variables that are the part's: what its row shows, what holds a
    /// value it shows, and what is on its way and on that of a part inside
    /// it. Those the others determine are among them.
    pub tells: BTreeSet<String>,
    /// The variables on its ways that a part above it does not have, its
    /// own among them.
    on_way: BTreeSet<String>,
    /// Every variable that the premises of its line give a value.
    has: BTreeSet<String>,
}

/// What a part has of the parts above it.
struct Line {
    /// What tells their rows apart, but what the part shows itself.
    known: BTreeSet<String>,
    /// The premises they read.
    taken: BTreeSet<usize>,
    /// Every variable that those give a value.
    had: BTreeSet<String>,
}

/// Something a way goes through: a variable or a premise.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Stop<'a> {
    Name(&'a str),
    Premise(usize),
    /// What the rule names as a constant, a way's begin as the rows above
    /// a part are.
    Constant,
}

/// The premises of a rule, as ways between their variables.
pub(super) struct Ways<'a> {
    premises: &'a [Syntax],
    /// The variables each premise names.
    read: &'a [Vec<String>],
    /// Whether each premise binds what it names. `unless` and a comparison
    /// bind nothing, so no way goes through one.
    binds: Vec<bool>,
    /// The premises that bind each variable.
    of: BTreeMap<&'a str, Vec<usize>>,
    functional: &'a dyn Fn(&str) -> bool,
}

impl<'a> Ways<'a> {
    pub fn new(
        premises: &'a [Syntax],
        read: &'a [Vec<String>],
        functional: &'a dyn Fn(&str) -> bool,
    ) -> Self {
        let binds: Vec<bool> = premises
            .iter()
            .map(|premise| !matches!(premise.applies(), Some("unless" | "<" | "<=" | ">" | ">=")))
            .collect();
        let mut of: BTreeMap<&str, Vec<usize>> = BTreeMap::new();
        for (at, names) in read.iter().enumerate().filter(|(at, _)| binds[*at]) {
            for name in names {
                of.entry(name).or_default().push(at);
            }
        }
        Self {
            premises,
            read,
            binds,
            of,
            functional,
        }
    }

    /// Whether premise `at` is of a constant, `(page:1 :s/has* ?m)`.
    fn of_constant(&self, at: usize) -> bool {
        read_parts(&self.premises[at])
            .is_some_and(|(_, subject, _)| !matches!(subject, Syntax::Variable(_) | Syntax::Blank))
    }

    /// The stops beside `stop`, none that names one of `shut`.
    fn beside(&self, stop: Stop<'a>, shut: &BTreeSet<String>) -> Vec<Stop<'a>> {
        let open = |at: &usize| !self.read[*at].iter().any(|name| shut.contains(name));
        match stop {
            Stop::Name(name) => self
                .of
                .get(name)
                .into_iter()
                .flatten()
                .filter(|at| open(at))
                .map(|at| Stop::Premise(*at))
                .collect(),
            Stop::Premise(at) => self.read[at]
                .iter()
                .map(|name| Stop::Name(name))
                .chain(self.of_constant(at).then_some(Stop::Constant))
                .collect(),
            Stop::Constant => (0..self.premises.len())
                .filter(|at| self.binds[*at] && self.of_constant(*at) && open(at))
                .map(Stop::Premise)
                .collect(),
        }
    }

    /// The way from `from` to the nearest of `ends`, itself left out, that
    /// goes neither through an end nor through `without`.
    fn way(
        &self,
        from: Stop<'a>,
        ends: &BTreeSet<Stop<'a>>,
        without: Option<Stop<'a>>,
        shut: &BTreeSet<String>,
    ) -> Option<Vec<Stop<'a>>> {
        let mut came: BTreeMap<Stop<'a>, Stop<'a>> = BTreeMap::new();
        let mut edge = vec![from];
        while !edge.is_empty() {
            let mut next = Vec::new();
            for stop in edge {
                for beside in self.beside(stop, shut) {
                    if beside == from || Some(beside) == without || came.contains_key(&beside) {
                        continue;
                    }
                    came.insert(beside, stop);
                    if ends.contains(&beside) {
                        let mut way = vec![beside];
                        while let Some(before) = came.get(way.last().expect("a way has a stop")) {
                            if *before == from {
                                break;
                            }
                            way.push(*before);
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

    /// Whether `stop` is on a way between two of `ends`: no one stop
    /// stands between it and all of them.
    fn is_between(
        &self,
        stop: Stop<'a>,
        ends: &BTreeSet<Stop<'a>>,
        shut: &BTreeSet<String>,
    ) -> bool {
        self.way(stop, ends, None, shut).is_some_and(|way| {
            way.iter()
                .all(|on| self.way(stop, ends, Some(*on), shut).is_some())
        })
    }

    /// Everything a way from `from` leads to, through none of `ends`:
    /// what is between, and the ends met.
    fn piece(
        &self,
        from: Stop<'a>,
        ends: &BTreeSet<Stop<'a>>,
        shut: &BTreeSet<String>,
    ) -> (BTreeSet<Stop<'a>>, BTreeSet<Stop<'a>>) {
        let (mut inside, mut met) = (BTreeSet::from([from]), BTreeSet::new());
        let mut edge = vec![from];
        while let Some(stop) = edge.pop() {
            for beside in self.beside(stop, shut) {
                if ends.contains(&beside) {
                    met.insert(beside);
                } else if inside.insert(beside) {
                    edge.push(beside);
                }
            }
        }
        (inside, met)
    }

    /// What holds the value `value`: what a read that gives it names beside
    /// it, an entry's key only the collection's, and where a formula gives
    /// it, what the formula is given and what holds that.
    fn holders(&self, value: &str, seen: &mut BTreeSet<String>) -> BTreeSet<String> {
        let mut held = BTreeSet::new();
        if !seen.insert(value.to_string()) {
            return held;
        }
        for at in self.of.get(value).into_iter().flatten() {
            let premise = &self.premises[*at];
            let beside = self.read[*at].iter().filter(|name| *name != value);
            if read_parts(premise).is_some() {
                let under = entry(premise)
                    .filter(|(_, key)| key.iter().any(|key| key == value))
                    .map(|(under, _)| under)
                    .unwrap_or_default();
                held.extend(beside.filter(|name| !under.contains(name)).cloned());
                continue;
            }
            // A formula: what it is given, where `value` is its answer.
            let answers = match premise {
                Syntax::Application(_, operand) => operand
                    .terms
                    .get("is")
                    .is_some_and(|is| names(is).iter().any(|name| name == value)),
                _ => false,
            };
            if !answers && premise.applies() != Some("==") {
                continue;
            }
            for given in beside {
                held.insert(given.clone());
                if !is_entity(self.premises, given) {
                    held.extend(self.holders(given, seen));
                }
            }
        }
        held
    }

    /// What each of `parts` reads. `shown` is what each shows that no part
    /// above it does, and `subject` is what the rule is of.
    pub fn give(
        &self,
        parts: &[Part],
        shown: &[BTreeSet<String>],
        subject: &[String],
    ) -> Vec<Reads> {
        // What several parts go through and a part above them determines is
        // read once, there.
        let mut once: Vec<BTreeSet<String>> = vec![BTreeSet::new(); parts.len()];
        loop {
            let given = self.give_with(parts, shown, subject, &once);
            let missing = self
                .shared(parts, shown, subject, &given)
                .or_else(|| self.unnamed(parts, shown, subject, &given));
            let Some((at, name)) = missing else {
                return given;
            };
            once[at].insert(name);
        }
    }

    fn give_with(
        &self,
        parts: &[Part],
        shown: &[BTreeSet<String>],
        subject: &[String],
        once: &[BTreeSet<String>],
    ) -> Vec<Reads> {
        let everywhere: BTreeSet<&String> = shown.iter().flatten().collect();
        // What the parts inside one show.
        let inside: Vec<BTreeSet<&String>> = (0..parts.len())
            .map(|at| {
                (0..parts.len())
                    .filter(|part| *part != at && above(parts, at, *part))
                    .flat_map(|part| &shown[part])
                    .collect()
            })
            .collect();
        let mut given: Vec<Reads> = Vec::new();
        // The parts above one stand before it.
        for (at, part) in parts.iter().enumerate() {
            let mut known: BTreeSet<String> = subject.iter().cloned().collect();
            let mut taken: BTreeSet<usize> = BTreeSet::new();
            let mut line = part.parent;
            let had = line.map(|above| given[above].has.clone());
            while let Some(above) = line {
                known.extend(given[above].tells.iter().cloned());
                taken.extend(&given[above].premises);
                line = parts[above].parent;
            }
            let mut tells = shown[at].clone();
            let entities = known
                .iter()
                .chain(
                    shown[at]
                        .iter()
                        .filter(|name| is_entity(self.premises, name)),
                )
                .cloned()
                .collect();
            let settled = determined(&entities, self.premises, self.functional);
            for value in shown[at].iter().filter(|name| !settled.contains(*name)) {
                // What a part inside this one shows is told apart there, so
                // that things stand under the tag they have in common.
                let held = self.holders(value, &mut BTreeSet::new());
                tells.extend(held.into_iter().filter(|name| !inside[at].contains(name)));
            }
            tells.extend(once[at].iter().cloned());
            // A row above may have as what holds its value what this row
            // shows: it is shown here all the same.
            known.retain(|name| !shown[at].contains(name));
            tells.retain(|name| !known.contains(name));
            let others: BTreeSet<String> = everywhere
                .iter()
                .filter(|name| !known.contains(**name) && !tells.contains(**name))
                .map(|name| name.to_string())
                .collect();
            let line = Line {
                known,
                taken,
                had: had.unwrap_or_default(),
            };
            given.push(self.read(at, line, tells, others));
        }
        // What is on a part's way and on that of one inside it is one for
        // the two of them.
        // Not so for what one inside it shows, which is told apart there; that
        // a part beside it shows the same makes no difference to its rows.
        for at in 0..parts.len() {
            let ways: BTreeSet<String> = (0..parts.len())
                .filter(|other| *other != at && above(parts, at, *other))
                .flat_map(|other| given[other].on_way.iter().cloned())
                .filter(|name| !inside[at].contains(name))
                .collect();
            let both: Vec<String> = given[at].on_way.intersection(&ways).cloned().collect();
            given[at].tells.extend(both);
        }
        given
    }

    /// What part `at` reads, whose rows `tells` tells apart and which stands
    /// under `line`. `others` is what other parts show.
    fn read(
        &self,
        at: usize,
        line: Line,
        tells: BTreeSet<String>,
        others: BTreeSet<String>,
    ) -> Reads {
        let Line { known, taken, had } = &line;
        let ends_of = |names: &'_ BTreeSet<String>| -> BTreeSet<Stop<'a>> {
            self.of
                .keys()
                .filter(|name| names.contains(**name))
                .map(|name| Stop::Name(name))
                .collect()
        };
        let mine = ends_of(&tells);
        let mut begins = ends_of(known);
        begins.insert(Stop::Constant);
        let ends: BTreeSet<Stop<'a>> = mine.union(&begins).copied().collect();
        // What another part shows is on no way of this one, unless there is
        // no way but through it.
        let open = BTreeSet::new();
        let mut shut = others.clone();
        for end in &mine {
            if self.way(*end, &begins, None, &open).is_none() || self.leads(*end, &begins, &shut) {
                continue;
            }
            for other in &others {
                if !self.leads(*end, &begins, &BTreeSet::from([other.clone()])) {
                    shut.remove(other);
                }
            }
        }
        let is_shut = |stop: &Stop| matches!(stop, Stop::Name(name) if shut.contains(*name));
        let mut premises = BTreeSet::new();
        let mut on_way: BTreeSet<String> = tells.clone();
        let mut has: BTreeSet<String> = known.union(&tells).chain(had).cloned().collect();
        let mut seen: BTreeSet<Stop<'a>> = BTreeSet::new();
        // The ways: what stands between two ends, one of them the part's.
        let from_mine: BTreeSet<Stop<'a>> = mine
            .iter()
            .flat_map(|end| self.beside(*end, &shut))
            .collect();
        for from in from_mine {
            if seen.contains(&from) {
                continue;
            }
            let (inside, _) = self.piece(from, &ends, &shut);
            for stop in &inside {
                if !self.is_between(*stop, &ends, &shut) {
                    continue;
                }
                match stop {
                    Stop::Premise(premise) => {
                        premises.insert(*premise);
                    }
                    Stop::Name(name) => {
                        on_way.insert(name.to_string());
                        has.insert(name.to_string());
                    }
                    Stop::Constant => {}
                }
            }
            seen.extend(inside);
        }
        // What hangs on a way, or for the root on nothing: a condition, or
        // the way to what another part shows.
        let ways: BTreeSet<Stop<'a>> = ends
            .iter()
            .copied()
            .chain(ends_of(&on_way))
            .chain(premises.iter().map(|premise| Stop::Premise(*premise)))
            .collect();
        let hung: BTreeSet<Stop<'a>> = ways
            .iter()
            .filter(|stop| at == 0 || !begins.contains(stop))
            .copied()
            .collect();
        let mut seen: BTreeSet<usize> = BTreeSet::new();
        for premise in (0..self.premises.len()).filter(|premise| self.binds[*premise]) {
            if premises.contains(&premise) || !seen.insert(premise) {
                continue;
            }
            let (inside, met) = self.piece(Stop::Premise(premise), &ways, &open);
            seen.extend(inside.iter().filter_map(|stop| match stop {
                Stop::Premise(premise) => Some(*premise),
                _ => None,
            }));
            let hangs = !met.is_disjoint(&hung) || at == 0 && met.is_empty();
            if !hangs || inside.iter().any(is_shut) {
                continue;
            }
            for stop in inside {
                match stop {
                    Stop::Premise(premise) => {
                        premises.insert(premise);
                    }
                    Stop::Name(name) => {
                        has.insert(name.to_string());
                    }
                    Stop::Constant => {}
                }
            }
        }
        // What a row shows is read by it, also where each premise that names
        // it leads on to what another part shows.
        for end in &mine {
            let Stop::Name(name) = end else { continue };
            let reads = |premise: &usize| self.read[*premise].iter().any(|read| read == name);
            if !premises.iter().chain(taken).any(reads) {
                premises.extend(self.of[name].iter().copied());
            }
        }
        // What a way's premise names beside the way, a value no one shows.
        for name in premises.iter().flat_map(|premise| &self.read[*premise]) {
            let loose = Stop::Name(name);
            if has.contains(name) || shut.contains(name) {
                continue;
            }
            let (inside, _) = self.piece(loose, &ways, &open);
            if !inside.iter().any(is_shut) {
                has.insert(name.clone());
            }
        }
        // `unless` and a comparison are read where all they name is, first
        // among the parts of a line that is so.
        for (premise, names) in self.read.iter().enumerate() {
            let bound = |name: &&String| self.of.contains_key(name.as_str());
            if !self.binds[premise] && names.iter().filter(bound).all(|name| has.contains(name)) {
                premises.insert(premise);
            }
        }
        // A part whose ways are all read above it reads them again: its
        // rows are what the line's premises leave open.
        let own: BTreeSet<usize> = premises.difference(taken).copied().collect();
        if !own.is_empty() {
            premises = own;
        }
        Reads {
            premises,
            tells,
            on_way,
            has,
        }
    }

    /// Whether a way leads from `from` to one of `ends`, going through none
    /// that names one of `shut` but through the part's other ends.
    fn leads(&self, from: Stop<'a>, ends: &BTreeSet<Stop<'a>>, shut: &BTreeSet<String>) -> bool {
        self.way(from, ends, None, shut).is_some()
    }

    /// A variable that no part has where a condition needs it, no row shows
    /// and the rows above determine, `?c` of `(unless (?c :c/hides* ?m))`
    /// beside `(?p :p/one ?c)`: it is had by the outermost part that has
    /// all else the condition names. The part, and the variable.
    fn unnamed(
        &self,
        parts: &[Part],
        shown: &[BTreeSet<String>],
        subject: &[String],
        given: &[Reads],
    ) -> Option<(usize, String)> {
        for (premise, names) in self.read.iter().enumerate() {
            if self.binds[premise] || given.iter().any(|reads| reads.premises.contains(&premise)) {
                continue;
            }
            // A part stands after those above it.
            for (at, reads) in given.iter().enumerate() {
                let known = self.line(parts, subject, given, at);
                let settled = determined(&known, self.premises, self.functional);
                let mut missing = names
                    .iter()
                    .filter(|name| {
                        self.of.contains_key(name.as_str()) && !reads.has.contains(*name)
                    })
                    .peekable();
                let hidden = |name: &&String| !shown.iter().any(|shown| shown.contains(*name));
                if let Some(first) = missing.peek().copied()
                    && missing.all(|name| hidden(&name) && settled.contains(name))
                {
                    return Some((at, first.clone()));
                }
            }
        }
        None
    }

    /// What tells the rows of `at` and of the parts above it apart.
    fn line(
        &self,
        parts: &[Part],
        subject: &[String],
        given: &[Reads],
        at: usize,
    ) -> BTreeSet<String> {
        (0..parts.len())
            .filter(|part| above(parts, *part, at))
            .flat_map(|part| given[part].tells.iter().cloned())
            .chain(subject.iter().cloned())
            .collect()
    }

    /// A variable that parts inside one go through, that no row shows, and
    /// that the part determines: with several of them, or where it is no
    /// further from what the part shows than from what they show, it is the
    /// part's. The part, and the variable.
    fn shared(
        &self,
        parts: &[Part],
        shown: &[BTreeSet<String>],
        subject: &[String],
        given: &[Reads],
    ) -> Option<(usize, String)> {
        let mut fixed: BTreeMap<String, BTreeSet<usize>> = BTreeMap::new();
        for (at, names) in shown.iter().enumerate() {
            for name in names {
                fixed.entry(name.clone()).or_default().insert(at);
            }
        }
        let near: Vec<BTreeMap<String, usize>> = shown
            .iter()
            .enumerate()
            .map(|(at, from)| reach(at, from, self.read, &fixed))
            .collect();
        let hidden: BTreeSet<&String> = given
            .iter()
            .flat_map(|reads| &reads.on_way)
            .filter(|name| !fixed.contains_key(*name))
            .collect();
        for name in hidden {
            let owners: BTreeSet<usize> = (0..parts.len())
                .filter(|at| given[*at].on_way.contains(name))
                .collect();
            for at in 0..parts.len() {
                if owners.contains(&at) || !owners.iter().all(|owner| above(parts, at, *owner)) {
                    continue;
                }
                let known = self.line(parts, subject, given, at);
                if !determined(&known, self.premises, self.functional).contains(name) {
                    continue;
                }
                let several = owners.len() > 1
                    && !parts[at]
                        .children
                        .iter()
                        .any(|child| owners.iter().all(|owner| above(parts, *child, *owner)));
                let least = owners
                    .iter()
                    .filter_map(|owner| near[*owner].get(name))
                    .min();
                let nearer = matches!(
                    (near[at].get(name), least),
                    (Some(here), Some(least)) if here <= least
                );
                if several || nearer {
                    return Some((at, name.clone()));
                }
            }
        }
        None
    }
}
