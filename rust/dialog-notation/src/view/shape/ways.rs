//! Which premises each part of a shape reads, and what tells its rows
//! apart (`design/views/differential-subscriptions.md`, §2 and §3.1).
//!
//! What tells a part's rows apart is what they show. The premises are ways
//! between variables. A part reads those on its own ways: what ties a thing
//! it shows to another, or to the rows it stands in ([`Ways::ties`]), and how
//! it comes by what is determined on those ([`Ways::comes_by`]). Each other
//! premise has one owner on a line of parts ([`Ways::owners`]): the outermost
//! that has the one thing it hangs on, or, where it is one more way between
//! things, the innermost that goes through one of them. A part beside another
//! is not on its line. A variable that is on a way and is no end of one is
//! asked for and tells no rows apart: there is one. So nothing here depends
//! on the order of the premises, on the names of variables, or on whether a
//! row writes what it determines.

use std::collections::{BTreeMap, BTreeSet};
use std::iter;

use super::{
    Part, above, determined, entry, fixes, is_entity, members_beside, names, reach, read_parts,
};
use crate::Syntax;
use crate::phase::ranked::place_of;

/// What a part reads, and what tells its rows apart.
#[derive(Clone, Debug, Default)]
pub(super) struct Reads {
    /// The premises, by their place among the rule's, that no part above
    /// it reads.
    pub premises: BTreeSet<usize>,
    /// The variables that are the part's: what its row shows, and what holds
    /// a value it shows. Those the others determine are among them. The rows
    /// of a set are told apart by the first alone ([`super::told`]).
    pub tells: BTreeSet<String>,
}

/// What a part has by itself, given the rows it stands in and what those
/// inside it show.
#[derive(Clone, Debug, Default)]
struct Own {
    /// What tells the rows above it apart, with the rule's subject.
    known: BTreeSet<String>,
    /// What its rows show, and what holds a value they show.
    tells: BTreeSet<String>,
    /// Of what tells the rows above apart, and of what its rows show, what
    /// nothing determines.
    from: (BTreeSet<String>, BTreeSet<String>),
    /// The premises on its ways, and those by which the rows determine what
    /// is on them.
    ways: BTreeSet<usize>,
    /// What those name that is on them.
    on_way: BTreeSet<String>,
    /// Of what its rows show, what ways lead to: what nothing determines, or
    /// all of it where the rows above determine it all, but for the page.
    /// That a row writes one more thing that it determines makes no
    /// difference to where anything is asked.
    counts: BTreeSet<String>,
    /// The premises on the ways to those.
    leads: BTreeSet<usize>,
    /// What it goes through, itself with it, from what stands above it and
    /// is determined by nothing.
    through: BTreeSet<String>,
    /// What it shows as the thing itself or as a text that one has one of.
    /// What leads there from a row around it is this part's.
    stands_for: BTreeSet<String>,
}

/// How the ends of a part's ways hang together: the groups that hang on no
/// row above, and each other end with how deep the rows stand that it hangs
/// on.
type Ties<'a> = (
    BTreeSet<BTreeSet<Stop<'a>>>,
    BTreeSet<(Stop<'a>, BTreeSet<usize>)>,
);

/// The ties of a part to the innermost row that holds each. One that hangs
/// on the row it stands in and on the page hangs on the row: the page alone
/// would have the same of it in every row.
fn innermost((loose, above): Ties<'_>) -> Ties<'_> {
    let last = |depths: BTreeSet<usize>| depths.last().copied().into_iter().collect();
    let above = above.into_iter().map(|(end, depths)| (end, last(depths)));
    (loose, above.collect())
}

/// The names of `inside` by how far inside they are, the nearest first.
fn by_place(inside: &BTreeMap<String, usize>) -> Vec<BTreeSet<String>> {
    let mut names: BTreeMap<usize, BTreeSet<String>> = BTreeMap::new();
    for (name, at) in inside {
        names.entry(*at).or_default().insert(name.clone());
    }
    names.into_values().collect()
}

/// The parts inside `at`, with how far inside.
fn within(parts: &[Part], at: usize) -> Vec<(usize, usize)> {
    let far = |part: usize| {
        let mut line = iter::successors(Some(part), |part| parts[*part].parent);
        line.position(|part| part == at)
    };
    (0..parts.len())
        .filter_map(|part| far(part).map(|far| (part, far)))
        .filter(|(_, far)| *far > 0)
        .collect()
}

/// Whether part `at` or one above it writes `name`.
fn writes_on(parts: &[Part], writes: &[BTreeSet<String>], at: usize, name: &str) -> bool {
    let mut line = iter::successors(Some(at), |part| parts[*part].parent);
    line.any(|part| writes[part].contains(name))
}

/// Each name once, with the least number it has.
fn least(names: impl IntoIterator<Item = (String, usize)>) -> BTreeMap<String, usize> {
    let mut found = BTreeMap::new();
    for (name, far) in names {
        let least = found.entry(name).or_insert(far);
        *least = far.min(*least);
    }
    found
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

/// No names.
static NONE: BTreeSet<String> = BTreeSet::new();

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
    /// The variables that may have no value, read required for the rows that
    /// show them.
    required: &'a BTreeSet<String>,
}

impl<'a> Ways<'a> {
    pub fn new(
        premises: &'a [Syntax],
        read: &'a [Vec<String>],
        required: &'a BTreeSet<String>,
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
            required,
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
                .filter(|name| !shut.contains(*name))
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
                    if beside == from || without == Some(beside) || came.contains_key(&beside) {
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

    /// Whether `stop` is on a way between two of `ends` that are two things.
    /// What `known` determines is one thing with it, as the page is with its
    /// one channel, and so is a thing with its name: a way between those ties
    /// nothing together.
    fn ties_two(
        &self,
        stop: Stop<'a>,
        ends: &BTreeSet<Stop<'a>>,
        known: &BTreeSet<String>,
        shut: &BTreeSet<String>,
    ) -> bool {
        let settled = determined(known, self.premises);
        let (_, ends_met) = self.piece(stop, ends, shut);
        let mut met: Vec<&str> = ends_met
            .iter()
            .filter_map(|end| match end {
                Stop::Name(name) if !settled.contains(*name) => Some(*name),
                _ => None,
            })
            .collect();
        // Each thing with what it determines, from the one that has most.
        let mut things = usize::from(met.len() < ends_met.len());
        while !met.is_empty() {
            let with = |name: &str| {
                let from = known.iter().cloned().chain([name.to_string()]).collect();
                determined(&from, self.premises)
            };
            let most = met.iter().map(|name| with(name));
            let most =
                most.max_by_key(|with| met.iter().filter(|name| with.contains(**name)).count());
            let most = most.expect("one is left");
            met.retain(|name| !most.contains(*name));
            things += 1;
        }
        things > 1 && self.is_between(stop, ends, shut)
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
    /// it, but another member of its record ([`members_beside`]), an entry's
    /// key only the collection's, and where a formula gives it, what the
    /// formula is given and what holds that.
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
                let members = members_beside(premise, value);
                let of_it = |name: &&String| !under.contains(name) && !members.contains(*name);
                held.extend(beside.filter(of_it).cloned());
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
    /// above it does, `writes` what it writes whether one above does or not,
    /// and `subject` is what the rule is of.
    ///
    /// A part has ways of its own ([`Own`]): those that tie a thing it shows
    /// to another, or to the rows it stands in. Each other premise is asked
    /// in one place on a line of parts, from the page to a part and what is
    /// inside it ([`owners`](Self::owners)):
    ///
    /// - one that hangs on a single thing, by the outermost part that has
    ///   that thing;
    /// - one that is one more way between things, by the innermost part that
    ///   goes through one of them.
    ///
    /// What is beside a part is not on its line, and makes no difference. So
    /// a read of a value that may be missing is the rows' that show it, and
    /// of what stands in them: read by a count beside them, it would leave
    /// out of the count what has no such value.
    pub fn give(
        &self,
        parts: &[Part],
        shown: &[BTreeSet<String>],
        writes: &[BTreeSet<String>],
        subject: &[String],
    ) -> Vec<Reads> {
        let own = self.own(parts, shown, writes, subject);
        let mut given: Vec<Reads> = Vec::new();
        for at in 0..parts.len() {
            let line: Vec<usize> = (0..parts.len())
                .filter(|part| above(parts, *part, at))
                .collect();
            let owners = self.owners(parts, &own, &given, &line);
            let taken: BTreeSet<usize> = line
                .iter()
                .filter(|part| **part != at)
                .flat_map(|part| given[*part].premises.iter().copied())
                .collect();
            let part = &own[at];
            // How it comes by what its rows and those above determine is read
            // too.
            let theirs = within(parts, at).into_iter();
            let theirs = theirs.flat_map(|(part, _)| own[part].stands_for.iter().cloned());
            let theirs: BTreeSet<String> = theirs.collect();
            let mine = |premise: &usize| owners[*premise] == Some(at);
            let mut premises: BTreeSet<usize> = (0..self.premises.len()).filter(mine).collect();
            premises.extend(&part.ways);
            let asked = self.names(&premises);
            premises.extend(self.comes_by(&part.from, &asked, &theirs));
            // A condition may be about something that a part above it finds,
            // but for a list beside this that shows it. Then this finds it
            // as that part would: by the way there from what it stands on,
            // and with all that is said of what is found on it.
            let had = self.names(&taken);
            let from: BTreeSet<String> = part.from.0.union(&part.from.1).cloned().collect();
            let settled = determined(&from, self.premises);
            let mut found: BTreeSet<String> = BTreeSet::new();
            loop {
                let bound = premises.union(&taken).copied();
                let bound = self.names(&bound.filter(|premise| self.binds[*premise]).collect());
                let mut open = self.names(&premises);
                open.retain(|name| !bound.contains(name) && !part.known.contains(name));
                open.extend(found.iter().cloned());
                let finds = |premise: &usize| {
                    let above = owners[*premise].is_some_and(|owner| owner != at);
                    let names = &self.read[*premise];
                    let new = !premises.contains(premise) && !taken.contains(premise);
                    let about = names.iter().any(|name| open.contains(name));
                    new && above && self.binds[*premise] && about
                };
                // An `unless` or a comparison finds nothing, but says something
                // of what is found.
                let says = |premise: &usize| {
                    let names = &self.read[*premise];
                    let new = !premises.contains(premise) && !taken.contains(premise);
                    let about = names.iter().any(|name| found.contains(name));
                    let of_inside = names.iter().any(|name| theirs.contains(name));
                    new && !self.binds[*premise] && about && !of_inside
                };
                let more: BTreeSet<usize> = (0..self.premises.len())
                    .filter(|premise| finds(premise) || says(premise))
                    .collect();
                if more.is_empty() {
                    break;
                }
                let names = self.names(&more);
                premises.extend(more);
                premises.extend(self.comes_by(&part.from, &names, &theirs));
                found.extend(names);
                found.retain(|name| !settled.contains(name) && !had.contains(name));
            }
            // What a row shows is read by it, also where nothing ties it to
            // another thing: first what nothing determines, as what reads
            // that may give the rest, and each time all of them at once.
            for names in [&part.counts, &part.tells] {
                let bound = premises.union(&taken).copied();
                let bound = self.names(&bound.filter(|premise| self.binds[*premise]).collect());
                let open = names.iter().filter(|name| !bound.contains(*name));
                let open = open.filter_map(|name| self.of.get(name.as_str()));
                premises.extend(open.flatten().copied().collect::<Vec<_>>());
            }
            premises.retain(|premise| {
                let mut required = self.read[*premise]
                    .iter()
                    .filter(|name| self.required.contains(*name));
                required.all(|name| writes_on(parts, writes, at, name))
            });
            if at == 0 && premises.is_empty() {
                premises = self.nearest(parts, shown, &own);
            }
            // A part whose ways are all read above it reads them again: its
            // rows are what the line's premises leave open. So it does one
            // that names what the part shows and those give no value, an
            // entry's key.
            let had = self.names(&taken);
            let shows_one = |premise: &usize| {
                let key = entry(&self.premises[*premise]).map(|(_, key)| key);
                let is_key = |name: &String| key.as_ref().is_some_and(|key| key.contains(name));
                let mut names = self.read[*premise].iter();
                self.binds[*premise]
                    && names.any(|name| {
                        part.tells.contains(name) && (!had.contains(name) || is_key(name))
                    })
            };
            let news: BTreeSet<usize> = premises
                .iter()
                .filter(|premise| !taken.contains(premise) || shows_one(premise))
                .copied()
                .collect();
            if !news.is_empty() {
                premises = news;
            }
            given.push(Reads {
                premises,
                tells: part.tells.clone(),
            });
        }
        given
    }

    /// The variables that `premises` name.
    fn names(&self, premises: &BTreeSet<usize>) -> BTreeSet<String> {
        let names = premises.iter().flat_map(|premise| &self.read[*premise]);
        names.cloned().collect()
    }

    /// Those of `names` that neither `beside` nor the rest of them determine.
    fn free_of(&self, names: &BTreeSet<String>, beside: &BTreeSet<String>) -> BTreeSet<String> {
        let with = |more: BTreeSet<String>| determined(&(beside | &more), self.premises);
        let given = with(BTreeSet::new());
        let free = |name: &&String| {
            let one = |name: &String| BTreeSet::from([name.clone()]);
            let others = names - &one(name);
            if given.contains(*name) {
                return false;
            }
            // Two that determine each other are both free.
            let by = with(one(name));
            let back = |other: &String| by.contains(other) && with(one(other)).contains(*name);
            !with(others.clone()).contains(*name) || others.iter().any(back)
        };
        names.iter().filter(free).cloned().collect()
    }

    /// What each of `parts` has by itself.
    fn own(
        &self,
        parts: &[Part],
        shown: &[BTreeSet<String>],
        writes: &[BTreeSet<String>],
        subject: &[String],
    ) -> Vec<Own> {
        let mut told = self.tells(parts, shown, subject);
        // A value read required for the rows that show it is theirs, and is
        // none of what holds a value that a part beside them shows.
        for (at, told) in told.iter_mut().enumerate() {
            told.retain(|name| !self.required.contains(name) || writes_on(parts, writes, at, name));
        }
        // What a part stands for, to the rows around it: whether they write
        // it too makes no difference.
        let held = self.held(parts, writes, subject, &told);
        let stands_for: Vec<BTreeSet<String>> = (0..parts.len())
            .map(|at| &(&told[at] | &held[at]) | &writes[at])
            .collect();
        let mut own: Vec<Own> = Vec::new();
        let subject: BTreeSet<String> = subject.iter().cloned().collect();
        // The parts above one stand before it.
        for at in 0..parts.len() {
            let mut known = subject.clone();
            let mut depth: BTreeMap<String, usize> = BTreeMap::new();
            let line = (0..at).filter(|part| above(parts, *part, at));
            for (far, part) in line.enumerate() {
                known.extend(own[part].tells.iter().cloned());
                depth.extend(own[part].tells.iter().map(|name| (name.clone(), far)));
            }
            known.retain(|name| !shown[at].contains(name));
            let mut tells = told[at].clone();
            tells.retain(|name| !known.contains(name));
            // Ways lead from and to what nothing determines, so that it makes
            // no difference what else a row writes.
            let mut from = self.free_of(&(&known - &subject), &subject);
            from.extend(subject.iter().cloned());
            let free = self.free_of(&tells, &known);
            let inside = within(parts, at).into_iter().flat_map(|(part, far)| {
                let names = stands_for[part].iter();
                names.map(move |name| (name.clone(), far))
            });
            let mut inside = least(inside);
            inside.retain(|name, _| !from.contains(name) && !free.contains(name));
            let ties = self.ties(&from, &free, &depth, &inside);
            let inside: BTreeSet<String> = inside.into_keys().collect();
            let mut counts = free.clone();
            if at == 0 {
                counts.clear();
            } else if counts.is_empty() {
                counts.extend(tells.iter().cloned());
            }
            let mut on: BTreeSet<String> = self.names(&ties);
            on.extend(counts.iter().cloned());
            let (mut leads, mut through) = self.chain(&from, &on, &inside);
            leads.extend(&ties);
            through.extend(on.iter().filter(|name| !from.contains(*name)).cloned());
            let from = (from, free);
            on.extend(tells.iter().cloned());
            let mut ways = ties.clone();
            ways.extend(self.comes_by(&from, &on, &inside));
            let mut on_way = self.names(&ways);
            on_way.extend(tells.iter().cloned());
            let stands_for = stands_for[at].clone();
            own.push(Own {
                known,
                tells,
                from,
                ways,
                on_way,
                counts,
                leads,
                through,
                stands_for,
            });
        }
        own
    }

    /// The premises on the ways that tie a thing among `free` to another, or
    /// to the rows above, which `known` tells apart. `inside` is what those
    /// inside show, with how far inside: it is on no way of this part, as
    /// long as the row holds together, and to the row it stands in, without.
    fn ties(
        &self,
        known: &BTreeSet<String>,
        free: &BTreeSet<String>,
        depth: &BTreeMap<String, usize>,
        inside: &BTreeMap<String, usize>,
    ) -> BTreeSet<usize> {
        let settled = determined(known, self.premises);
        let ends = self.stops(free);
        let mut begins = self.stops(known);
        begins.insert(Stop::Constant);
        let stops: BTreeSet<Stop<'a>> = ends.union(&begins).copied().collect();
        let within = by_place(inside);
        let ties = |shut: &BTreeSet<String>| innermost(self.tied(&ends, &begins, depth, shut));
        let (mut shut, taken_in) = self.given_up(&within, &ties);
        let rest: BTreeSet<String> = within.into_iter().skip(taken_in).flatten().collect();
        shut.extend(self.shut(rest, &stops, &shut, &ties));
        // All that the rows above determine is one thing with them.
        let mut stops = stops;
        stops.extend(self.stops(&settled.difference(&shut).cloned().collect()));
        (0..self.premises.len())
            .filter(|at| self.binds[*at])
            .filter(|at| !self.read[*at].iter().any(|name| shut.contains(name)))
            .filter(|at| self.ties_two(Stop::Premise(*at), &stops, known, &shut))
            .collect()
    }

    /// Which part asks each premise, as one sees it from part `at`: among
    /// those of its `line`, itself the last, and what is inside it. `None`
    /// where that is one inside, or none here.
    fn owners(
        &self,
        parts: &[Part],
        own: &[Own],
        given: &[Reads],
        line: &[usize],
    ) -> Vec<Option<usize>> {
        let at = line[line.len() - 1];
        let inside: Vec<usize> = within(parts, at)
            .into_iter()
            .map(|(part, _)| part)
            .collect();
        let all: Vec<usize> = line.iter().chain(&inside).copied().collect();
        let mut owners: Vec<Option<usize>> = vec![None; self.premises.len()];
        let subject = &own[0].known;
        let mut ends = self.stops(subject);
        ends.insert(Stop::Constant);
        for part in &all {
            ends.extend(self.stops(&own[*part].counts));
        }
        let between: BTreeSet<Stop<'a>> = (0..self.premises.len())
            .filter(|premise| self.binds[*premise])
            .map(Stop::Premise)
            .chain(self.of.keys().map(|name| Stop::Name(name)))
            .filter(|stop| ends.contains(stop) || self.is_between(*stop, &ends, &NONE))
            .chain([Stop::Constant])
            .collect();
        // What each of the line has: what its row shows and determines, but
        // what leads there through a thing that one inside stands for, and
        // what it finds on its ways.
        let has: Vec<(BTreeSet<String>, BTreeSet<String>)> = line
            .iter()
            .map(|part| {
                let (above_it, its) = &own[*part].from;
                let from: BTreeSet<String> = above_it.union(its).cloned().collect();
                let from = &from | &own[*part].counts;
                let theirs = all
                    .iter()
                    .filter(|other| *other != part && above(parts, *part, **other));
                let mut theirs: BTreeSet<String> = theirs
                    .flat_map(|other| own[*other].stands_for.iter().cloned())
                    .collect();
                theirs.retain(|name| !from.contains(name));
                let others = self.premises.iter().zip(self.read);
                let others =
                    others.filter(|(_, names)| !names.iter().any(|name| theirs.contains(name)));
                let others: Vec<Syntax> = others.map(|(premise, _)| premise.clone()).collect();
                let has = determined(&from, &others);
                let settled = determined(&from, self.premises);
                let finds = own[*part].on_way.difference(&settled).cloned().collect();
                (has, finds)
            })
            .collect();
        for part in line.iter().rev() {
            for premise in &own[*part].ways {
                owners[*premise] = Some(*part);
            }
        }
        let ways: BTreeSet<usize> = all
            .iter()
            .flat_map(|part| own[*part].leads.iter().copied())
            .collect();
        // One more way between things: the innermost that goes through one.
        let met: BTreeSet<String> = all
            .iter()
            .flat_map(|part| own[*part].through.iter().cloned())
            .collect();
        let mut things = self.stops(&met);
        things.extend(self.stops(&own[0].known));
        things.insert(Stop::Constant);
        let on_ways = ways.iter().map(|premise| Stop::Premise(*premise));
        things.extend(on_ways);
        let mut seen: BTreeSet<usize> = BTreeSet::new();
        for premise in 0..self.premises.len() {
            if !between.contains(&Stop::Premise(premise))
                || ways.contains(&premise)
                || !seen.insert(premise)
            {
                continue;
            }
            let (more, leads) = self.piece(Stop::Premise(premise), &things, &NONE);
            let goes = |part: &&usize| {
                let through = |stop: &Stop| matches!(stop, Stop::Name(name) if own[**part].through.contains(*name));
                leads.iter().any(through)
            };
            let theirs = inside.iter().any(|part| goes(&part));
            let owner = line.iter().rev().find(goes).copied().or(Some(0));
            for stop in more {
                if let Stop::Premise(premise) = stop
                    && between.contains(&stop)
                {
                    seen.insert(premise);
                    owners[premise] = owner.filter(|_| !theirs);
                }
            }
        }
        // What each of the line finds on those.
        let beside: Vec<BTreeSet<String>> = line
            .iter()
            .map(|part| {
                let mine = |at: &usize| owners[*at] == Some(*part) && !ways.contains(at);
                self.names(&(0..owners.len()).filter(mine).collect())
            })
            .collect();
        // What hangs on one thing: the outermost that has it. How a part
        // comes by what it shows is its own, also where that tells no rows
        // apart: the page's name beside its tags.
        let theirs = all.iter().flat_map(|part| own[*part].ways.iter());
        let ways: BTreeSet<usize> = ways.iter().chain(theirs).copied().collect();
        let mut seen: BTreeSet<usize> = BTreeSet::new();
        for premise in 0..self.premises.len() {
            let on = Stop::Premise(premise);
            if !self.binds[premise]
                || between.contains(&on)
                || ways.contains(&premise)
                || !seen.insert(premise)
            {
                continue;
            }
            let mut stops = between.clone();
            stops.extend(ways.iter().map(|premise| Stop::Premise(*premise)));
            let (hangs, on) = self.piece(on, &stops, &NONE);
            // One about a thing that a part above finds, and does not ask for
            // a list beside this, is asked where that thing is found again.
            let asked = |place: usize| {
                let part = line[place];
                part == at || given[part].premises.contains(&premise)
            };
            let holds = |place: &usize| {
                let (has, finds) = &has[*place];
                on.iter().all(|on| match on {
                    Stop::Name(name) => {
                        let on_way = finds.contains(*name) || beside[*place].contains(*name);
                        has.contains(*name) || asked(*place) && on_way
                    }
                    Stop::Premise(on) => owners[*on] == Some(line[*place]),
                    Stop::Constant => true,
                })
            };
            let owner = (0..line.len()).find(holds).map(|place| line[place]);
            for stop in hangs {
                if let Stop::Premise(premise) = stop {
                    seen.insert(premise);
                    owners[premise] = owner;
                }
            }
        }
        // `unless` and a comparison are asked where all they name is, first
        // on the line.
        for premise in (0..self.premises.len()).filter(|premise| !self.binds[*premise]) {
            let mut had: BTreeSet<String> = BTreeSet::new();
            owners[premise] = line.iter().zip(&has).find_map(|(part, (has, finds))| {
                had.extend(has.union(finds).cloned());
                let asked = (0..self.premises.len())
                    .filter(|at| self.binds[*at] && owners[*at] == Some(*part));
                had.extend(self.names(&asked.collect()));
                let mut names = self.read[premise].iter();
                names
                    .all(|name| had.contains(name) || !self.of.contains_key(name.as_str()))
                    .then_some(*part)
            });
        }
        owners
    }

    /// What the page reads its subject by where nothing but its lists reads
    /// it, `?c` of `(?app :app/channel ?c)` for a page of the channel's
    /// messages: the way to the nearest of what it determines and they go
    /// through. A page is there for each subject its own premises find.
    fn nearest(&self, parts: &[Part], shown: &[BTreeSet<String>], own: &[Own]) -> BTreeSet<usize> {
        let known = &own[0].known;
        if parts.len() == 1 || known.is_empty() {
            return BTreeSet::new();
        }
        let settled = determined(known, self.premises);
        let near = reach(0, known, self.read, &BTreeMap::new());
        let through: BTreeSet<&String> = own.iter().flat_map(|own| &own.through).collect();
        let hidden = |name: &&String| {
            !shown.iter().any(|shown| shown.contains(*name)) && settled.contains(*name)
        };
        let of: Vec<&String> = through.into_iter().filter(hidden).collect();
        let least = of.iter().filter_map(|name| near.get(*name)).min();
        let nearest = of.iter().filter(|name| near.get(**name) == least);
        let nearest = nearest.map(|name| name.to_string()).collect();
        self.chain(known, &nearest, &NONE).0
    }

    /// What each part shows, with what holds a value it shows, that no part
    /// above it has: the variables that tell its rows apart. A holder that a
    /// part inside this one shows is told apart there, so that things stand
    /// under the tag they have in common.
    fn tells(
        &self,
        parts: &[Part],
        shown: &[BTreeSet<String>],
        subject: &[String],
    ) -> Vec<BTreeSet<String>> {
        let mut tells: Vec<BTreeSet<String>> = Vec::new();
        // The parts above one stand before it.
        for (at, own) in shown.iter().enumerate() {
            let mut known: BTreeSet<String> = subject.iter().cloned().collect();
            for part in (0..at).filter(|part| above(parts, *part, at)) {
                known.extend(tells[part].iter().cloned());
            }
            let one = determined(&known, self.premises);
            // A case is an entity to the engine, and a row in the order of its
            // place is of what has it, as one in the order of a number is.
            let places = own.iter().filter_map(|name| place_of(self.premises, name));
            let placed: BTreeSet<String> = places.collect();
            let things = own.iter().filter(|name| !placed.contains(*name));
            let entities = things.filter(|name| is_entity(self.premises, name));
            let entities = known.iter().chain(entities).cloned().collect();
            let settled = determined(&entities, self.premises);
            let mut shows = own.clone();
            for value in own.iter().filter(|name| !settled.contains(*name)) {
                let mut held = self.holders(value, &mut BTreeSet::new());
                for (part, _) in within(parts, at) {
                    held.retain(|name| !shown[part].contains(name));
                }
                // What the rows above determine is theirs, as the page's one
                // channel is where a list shows its messages.
                shows.extend(held.difference(&one).cloned());
            }
            // A row above may have as what holds its value what this row
            // shows: it is shown here all the same.
            shows.retain(|name| own.contains(name) || !known.contains(name));
            tells.push(shows);
        }
        tells
    }

    /// Which of `ends` hang together, and which on the rows above, whose
    /// `begins` are as deep as `depth` says, where no way goes through what
    /// `shut` names.
    fn tied(
        &self,
        ends: &BTreeSet<Stop<'a>>,
        begins: &BTreeSet<Stop<'a>>,
        depth: &BTreeMap<String, usize>,
        shut: &BTreeSet<String>,
    ) -> Ties<'a> {
        let (mut loose, mut above) = (BTreeSet::new(), BTreeSet::new());
        for end in ends {
            let (inside, met) = self.piece(*end, begins, shut);
            if met.is_empty() {
                loose.insert(inside.intersection(ends).copied().collect());
                continue;
            }
            let depths = met.iter().map(|begin| match begin {
                Stop::Name(name) => depth.get(*name).copied().unwrap_or_default(),
                _ => 0,
            });
            above.insert((*end, depths.collect()));
        }
        (loose, above)
    }

    /// Those of `names` that no way goes through, where `ties` says how the
    /// part's ends hang together beside what is `shut` already. One that
    /// changes that by itself is open. `None` where several do it together,
    /// each of which could be left out.
    fn free(
        &self,
        names: &BTreeSet<String>,
        shut: &BTreeSet<String>,
        ties: &dyn Fn(&BTreeSet<String>) -> Ties<'a>,
    ) -> Option<BTreeSet<String>> {
        let whole = ties(shut);
        let same = |names: &BTreeSet<String>| ties(&shut.union(names).cloned().collect()) == whole;
        if same(names) {
            return Some(names.clone());
        }
        let free: BTreeSet<String> = names
            .iter()
            .filter(|name| same(&BTreeSet::from([name.to_string()])))
            .cloned()
            .collect();
        same(&free).then_some(free)
    }

    /// What a part gives up of `names`, the nearest lists' first: what a list
    /// further in needs is given up beside what those around it are given.
    /// And how many of `names` that takes in: up to the first where the part
    /// could give up any and not all.
    fn given_up(
        &self,
        names: &[BTreeSet<String>],
        ties: &dyn Fn(&BTreeSet<String>) -> Ties<'a>,
    ) -> (BTreeSet<String>, usize) {
        let mut shut = BTreeSet::new();
        for (at, names) in names.iter().enumerate() {
            let Some(free) = self.free(names, &shut, ties) else {
                return (shut, at);
            };
            shut.extend(free);
        }
        (shut, names.len())
    }

    /// [`free`](Self::free), where a part could leave out any of several and
    /// not all: none then that is on a way between two of `stops`.
    fn shut(
        &self,
        mut names: BTreeSet<String>,
        stops: &BTreeSet<Stop<'a>>,
        shut: &BTreeSet<String>,
        ties: &dyn Fn(&BTreeSet<String>) -> Ties<'a>,
    ) -> BTreeSet<String> {
        if let Some(free) = self.free(&names, shut, ties) {
            return free;
        }
        let whole = ties(shut);
        names.retain(|name| {
            let without = shut.iter().chain([name]).cloned().collect();
            // An entry's key is on no way, and the entry is on one.
            let Some((name, read)) = self.of.get_key_value(name.as_str()) else {
                return true;
            };
            let of = read.iter().map(|premise| Stop::Premise(*premise));
            let mut of = of.chain([Stop::Name(name)]);
            ties(&without) == whole && !of.any(|stop| self.is_between(stop, stops, shut))
        });
        names
    }

    /// What holds a value each part shows that the rows above it determine,
    /// `?a` of the `?x` of `(?p :p/by ?a) (?a :a/name ?x)`: it tells nothing
    /// apart, and is that part's as the entity would be, were it shown.
    fn held(
        &self,
        parts: &[Part],
        shown: &[BTreeSet<String>],
        subject: &[String],
        told: &[BTreeSet<String>],
    ) -> Vec<BTreeSet<String>> {
        let held = |(at, own): (usize, &BTreeSet<String>)| {
            let subject: BTreeSet<String> = subject.iter().cloned().collect();
            let known = (0..at).filter(|part| above(parts, *part, at));
            let known = known.flat_map(|part| told[part].iter().cloned()).collect();
            // It makes no difference whether a row above writes it.
            let mut known = self.free_of(&known, &subject);
            known.extend(subject);
            let values = own.iter().filter(|name| !is_entity(self.premises, name));
            values
                .flat_map(|value| {
                    let (by, _) =
                        self.chain(&known, &BTreeSet::from([value.clone()]), &BTreeSet::new());
                    let by = by.into_iter().filter(|at| self.read[*at].contains(value));
                    by.flat_map(|at| self.hold(at, value))
                        .filter(|name| !known.contains(name))
                        .collect::<Vec<_>>()
                })
                .collect()
        };
        shown.iter().enumerate().map(held).collect()
    }

    /// What holds `value` in premise `at`: the others it names, but what
    /// it determines beside the value, another field of the same record.
    fn hold(&self, at: usize, value: &String) -> Vec<String> {
        let names = &self.read[at];
        let members = members_beside(&self.premises[at], value);
        let holds = |name: &&String| {
            let rest = names
                .iter()
                .filter(|other| other != name && *other != value);
            let rest = rest.cloned().collect();
            *name != value
                && !members.contains(*name)
                && !fixes(&self.premises[at], &rest).contains(*name)
        };
        names.iter().filter(holds).cloned().collect()
    }

    /// The variables of `names` that a premise binds.
    fn stops(&self, names: &BTreeSet<String>) -> BTreeSet<Stop<'a>> {
        self.of
            .keys()
            .filter(|name| names.contains(**name))
            .map(|name| Stop::Name(name))
            .collect()
    }

    /// The premises by which a part comes by `names`. `from` is what nothing
    /// determines, of the rows above it and of its own. What the rows above
    /// determine is come by from those: the page's author is the page's,
    /// also where a row shows someone who has the same.
    fn comes_by(
        &self,
        (above, own): &(BTreeSet<String>, BTreeSet<String>),
        names: &BTreeSet<String>,
        others: &BTreeSet<String>,
    ) -> BTreeSet<usize> {
        let settled = determined(above, self.premises);
        let from = settled.union(own).cloned().collect();
        let (mut premises, _) = self.chain(&from, names, others);
        let mut names = names.clone();
        names.extend(self.names(&premises));
        names.retain(|name| settled.contains(name));
        premises.extend(self.chain(above, &names, others).0);
        premises
    }

    /// The premises that determine `names` from `from` in the fewest steps,
    /// all of them where several do, but none that names more of `others`
    /// than another does, and what they go through.
    fn chain(
        &self,
        from: &BTreeSet<String>,
        names: &BTreeSet<String>,
        others: &BTreeSet<String>,
    ) -> (BTreeSet<usize>, BTreeSet<String>) {
        let mut settled = from.clone();
        let mut by: BTreeMap<String, Vec<usize>> = BTreeMap::new();
        loop {
            let mut next: BTreeMap<String, Vec<usize>> = BTreeMap::new();
            let fixing = self.premises.iter().enumerate();
            for (at, premise) in fixing.filter(|(at, _)| self.binds[*at]) {
                for name in fixes(premise, &settled) {
                    if !settled.contains(&name) {
                        next.entry(name).or_default().push(at);
                    }
                }
            }
            if next.is_empty() {
                break;
            }
            for reads in next.values_mut() {
                let theirs = |at: usize| -> BTreeSet<&String> {
                    let names = self.read[at].iter();
                    names.filter(|name| others.contains(*name)).collect()
                };
                let less = |at: usize, than: usize| {
                    let (some, more) = (theirs(at), theirs(than));
                    some.len() < more.len() && some.is_subset(&more)
                };
                let all = reads.clone();
                reads.retain(|at| !all.iter().any(|other| less(*other, *at)));
            }
            settled.extend(next.keys().cloned());
            by.append(&mut next);
        }
        let (mut premises, mut through) = (BTreeSet::new(), BTreeSet::new());
        let mut edge: Vec<String> = names.iter().cloned().collect();
        while let Some(name) = edge.pop() {
            let Some(reads) = by.get(&name) else { continue };
            if through.insert(name) {
                premises.extend(reads);
                // What else a premise determines is not on the way there.
                for at in reads {
                    let beside = self.read[*at].iter();
                    edge.extend(
                        beside
                            .filter(|name| by.get(*name).is_none_or(|by| !by.contains(at)))
                            .cloned(),
                    );
                }
            }
        }
        (premises, through)
    }
}
