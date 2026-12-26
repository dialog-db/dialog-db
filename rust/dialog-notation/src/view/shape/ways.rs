//! Which premises each part of a shape reads, and what tells its rows
//! apart (`design/views/differential-subscriptions.md`, §2 and §3.1).
//!
//! What tells a part's rows apart is what they show. The premises are ways
//! between variables: what a row shows, with what holds a shown value, are
//! the ends its ways lead to, and the ways begin at the rows above it. A
//! part reads the premises on its own ways, and the conditions that hang on
//! them. What only leads on to something that a part inside it shows is
//! that part's; a part beside it is never looked at ([`Ways::give`]). What
//! the rows of a part determine is asked by that part, unless one inside
//! shows what it leads to ([`Ways::unasked`]). A variable that is on a way
//! and is no end of one is asked for and tells no rows apart: there is one.
//! So nothing here depends on the order of the premises or on the names of
//! variables.

use std::collections::{BTreeMap, BTreeSet};
use std::iter;

use super::{Part, above, determined, entry, fixes, is_entity, names, reach, read_parts};
use crate::Syntax;

/// What a part reads, and what tells its rows apart.
#[derive(Clone, Debug, Default)]
pub(super) struct Reads {
    /// The premises, by their place among the rule's, that no part above
    /// it reads.
    pub premises: BTreeSet<usize>,
    /// The variables that are the part's: what its row shows, what holds a
    /// value it shows, and what it reads once for the parts inside it. Those
    /// the others determine are among them.
    pub tells: BTreeSet<String>,
    /// The variables on its ways that a part above it does not have, its
    /// own among them.
    on_way: BTreeSet<String>,
    /// Every variable that the premises of its line give a value.
    has: BTreeSet<String>,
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

/// What a part has of the parts above it.
struct Line {
    /// How deep the row stands that has each of `known`, the page's at 0.
    depth: BTreeMap<String, usize>,
    /// What tells their rows apart, but what the part shows itself.
    known: BTreeSet<String>,
    /// The premises they read.
    taken: BTreeSet<usize>,
    /// Every variable that those give a value.
    had: BTreeSet<String>,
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
    /// What one determines beside `known` is one thing with it, as the page
    /// is with its one channel: two ways between those are a check of it.
    fn ties_two(
        &self,
        stop: Stop<'a>,
        ends: &BTreeSet<Stop<'a>>,
        known: &BTreeSet<String>,
    ) -> bool {
        let (_, ends_met) = self.piece(stop, ends, &NONE);
        let settled = determined(known, self.premises, self.functional);
        let mut met: Vec<&str> = ends_met
            .iter()
            .filter_map(|end| match end {
                Stop::Name(name) if !settled.contains(*name) => Some(*name),
                _ => None,
            })
            .collect();
        let above = met.len() < ends_met.len();
        // Each thing with what it determines, from the one that has most.
        let mut things = usize::from(above);
        while !met.is_empty() {
            let with = |name: &str| {
                let from = known.iter().cloned().chain([name.to_string()]).collect();
                determined(&from, self.premises, self.functional)
            };
            let most = met.iter().map(|name| with(name));
            let most =
                most.max_by_key(|with| met.iter().filter(|name| with.contains(**name)).count());
            let most = most.expect("one is left");
            met.retain(|name| !most.contains(*name));
            things += 1;
        }
        things > 1 && self.is_between(stop, ends, &NONE)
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
    ///
    /// The rows of a part follow from the premises, the rows it stands in and
    /// what stands inside its own row. So it is given what it has with those
    /// alone, and nothing beside it is there to make a difference.
    pub fn give(
        &self,
        parts: &[Part],
        shown: &[BTreeSet<String>],
        subject: &[String],
    ) -> Vec<Reads> {
        let mut given: Vec<Reads> = Vec::new();
        for at in 0..parts.len() {
            let on_line = |part: usize| above(parts, part, at) || above(parts, at, part);
            let line: Vec<usize> = (0..parts.len()).filter(|part| on_line(*part)).collect();
            let place = |part: usize| line.iter().position(|on| *on == part);
            let alone: Vec<Part> = line
                .iter()
                .map(|part| {
                    let mut part = parts[*part].clone();
                    part.parent = part.parent.and_then(place);
                    part
                })
                .collect();
            let shows: Vec<BTreeSet<String>> =
                line.iter().map(|part| shown[*part].clone()).collect();
            let mut alone = self.give_line(&alone, &shows, subject);
            let mine = place(at).expect("a part is on its line");
            let mut own = std::mem::take(&mut alone[mine]);
            // What a part above it has there and not here, it finds itself.
            // What that part reads here and not there it has.
            let (mut had, mut taken) = (BTreeSet::new(), BTreeSet::new());
            let (mut had_there, mut taken_there) = (BTreeSet::new(), BTreeSet::new());
            for (there, part) in line.iter().enumerate() {
                if *part != at && above(parts, *part, at) {
                    had.extend(given[*part].tells.iter().cloned());
                    taken.extend(given[*part].premises.iter().copied());
                    had_there.append(&mut alone[there].tells);
                    taken_there.append(&mut alone[there].premises);
                }
            }
            let news = |premise: &usize| !taken.contains(premise) || taken_there.contains(premise);
            if own.premises.iter().any(news) {
                own.premises.retain(news);
            }
            had.extend(subject.iter().cloned());
            // So it does what a premise of its own names, a condition's, and
            // none gives a value here.
            let names = |premises: &BTreeSet<usize>| {
                let names = premises.iter().flat_map(|premise| &self.read[*premise]);
                names.cloned().collect::<BTreeSet<String>>()
            };
            let named = names(&own.premises);
            let mut missing: BTreeSet<String> = had_there.difference(&had).cloned().collect();
            // One that only a list inside this goes through is for that list
            // to find.
            missing.retain(|name| named.contains(name) || shown[at].contains(name));
            own.tells.extend(missing.iter().cloned());
            let binding = |premise: &&usize| self.binds[**premise];
            let bound = own.premises.union(&taken).filter(binding);
            let bound = names(&bound.copied().collect());
            let unbound = names(&own.premises).into_iter();
            missing.extend(unbound.filter(|name| !bound.contains(name) && !had.contains(name)));
            let (by, _) = self.chain(&had, &missing, &shown[at]);
            own.premises.extend(by.difference(&taken));
            // One that nothing determines is found as the part above found it.
            loop {
                let bound = own.premises.union(&taken).filter(binding);
                let bound = names(&bound.copied().collect());
                let mut open = names(&own.premises);
                open.retain(|name| missing.contains(name) && !bound.contains(name));
                let finds = |premise: &&usize| {
                    let mut names = self.read[**premise].iter();
                    names.any(|name| open.contains(name))
                };
                let more: Vec<usize> = taken_there
                    .difference(&own.premises)
                    .filter(finds)
                    .copied()
                    .collect();
                if more.is_empty() {
                    break;
                }
                for premise in more {
                    missing.extend(self.read[premise].iter().cloned());
                    own.premises.insert(premise);
                }
            }
            // What a part above asks there and not here, since one beside this
            // shows what it leads to, this part asks itself: where it is about
            // a thing that this goes through and the rows above do not
            // determine, and where it is one more way to such a thing.
            let settled = determined(&had, self.premises, self.functional);
            loop {
                let on_ways = names(&own.premises);
                let mut open = on_ways.clone();
                open.retain(|name| !settled.contains(name));
                let bound = own.premises.union(&taken).filter(binding);
                let bound = names(&bound.copied().collect());
                let about = |premise: &&usize| {
                    let read = &self.read[**premise];
                    let way = self.binds[**premise]
                        && read
                            .iter()
                            .any(|name| on_ways.contains(name) && !had.contains(name))
                        && read.len() > 1
                        && read
                            .iter()
                            .all(|name| on_ways.contains(name) || had.contains(name));
                    let hangs = read.iter().any(|name| open.contains(name));
                    way || hangs
                        && (self.binds[**premise]
                            || read.iter().all(|name| {
                                bound.contains(name)
                                    || had.contains(name)
                                    || !self.of.contains_key(name.as_str())
                            }))
                };
                let asked = taken_there.difference(&taken).filter(about);
                let more: Vec<usize> = asked
                    .filter(|premise| !own.premises.contains(premise))
                    .copied()
                    .collect();
                if more.is_empty() {
                    break;
                }
                own.premises.extend(more);
            }
            own.tells
                .retain(|name| !had.contains(name) || shown[at].contains(name));
            given.push(own);
        }
        given
    }

    /// [`give`](Self::give) for one line of parts and what is inside it.
    fn give_line(
        &self,
        parts: &[Part],
        shown: &[BTreeSet<String>],
        subject: &[String],
    ) -> Vec<Reads> {
        // What parts inside one go through and that one asks something of is
        // read there, once.
        let mut once: Vec<BTreeSet<String>> = vec![BTreeSet::new(); parts.len()];
        // What each goes through and does not show, which is no less its own
        // for a part above it than what it shows.
        let mut goes: Vec<BTreeSet<String>> = vec![BTreeSet::new(); parts.len()];
        loop {
            let given = self.give_with(parts, shown, subject, &once, &goes);
            let mut more = false;
            for (goes, given) in goes.iter_mut().zip(&given) {
                for name in given.on_way.difference(&given.tells) {
                    more |= goes.insert(name.clone());
                }
            }
            if more {
                continue;
            }
            let mut missing = self.unnamed(parts, shown, subject, &given);
            if missing.is_empty() {
                missing = self.unasked(parts, shown, subject, &once, &given);
            }
            if missing.is_empty() {
                missing = self.nearest(parts, shown, subject, &given);
            }
            if missing.is_empty() {
                return given;
            }
            for (at, name) in missing {
                // It is determined by what tells the part's rows apart, which
                // stays the part's then.
                once[at].extend(given[at].tells.iter().cloned());
                once[at].insert(name);
            }
            // Those inside begin at that now, and go through less.
            goes.iter_mut().for_each(BTreeSet::clear);
        }
    }

    /// What each part shows, with what holds a value it shows, that no part
    /// above it has: the variables that tell its rows apart. A holder that a
    /// part inside this one shows is told apart there, so that things stand
    /// under the tag they have in common.
    ///
    /// And beside that the holders that the rows above determine: they tell
    /// nothing apart here, and the way to them is the part's all the same.
    fn tells(
        &self,
        parts: &[Part],
        shown: &[BTreeSet<String>],
        subject: &[String],
        once: &[BTreeSet<String>],
    ) -> (Vec<BTreeSet<String>>, Vec<BTreeSet<String>>) {
        let mut tells: Vec<BTreeSet<String>> = Vec::new();
        let mut through = vec![BTreeSet::new(); parts.len()];
        // The parts above one stand before it.
        for (at, own) in shown.iter().enumerate() {
            let mut known: BTreeSet<String> = subject.iter().cloned().collect();
            for part in (0..at).filter(|part| above(parts, *part, at)) {
                known.extend(tells[part].iter().chain(&once[part]).cloned());
            }
            let one = determined(&known, self.premises, self.functional);
            let entities = own.iter().filter(|name| is_entity(self.premises, name));
            let entities = known.iter().chain(entities).cloned().collect();
            let settled = determined(&entities, self.premises, self.functional);
            let mut shows = own.clone();
            for value in own.iter().filter(|name| !settled.contains(*name)) {
                let mut held = self.holders(value, &mut BTreeSet::new());
                for (part, _) in within(parts, at) {
                    held.retain(|name| !shown[part].contains(name));
                }
                // What the rows above determine is theirs, as the page's one
                // channel is where a list shows its messages.
                through[at].extend(held.intersection(&one).cloned());
                shows.extend(held.difference(&one).cloned());
            }
            // A row above may have as what holds its value what this row
            // shows: it is shown here all the same.
            shows.retain(|name| own.contains(name) || !known.contains(name));
            tells.push(shows);
        }
        (tells, through)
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

    /// How deep the row of `at` or above it stands that each variable tells
    /// apart, the page's at 0.
    fn depth(&self, parts: &[Part], given: &[Reads], at: usize) -> BTreeMap<String, usize> {
        let mut line = vec![at];
        while let Some(parent) = parts[line[line.len() - 1]].parent {
            line.push(parent);
        }
        line.iter()
            .rev()
            .enumerate()
            .flat_map(|(depth, part)| given[*part].tells.iter().map(move |name| (name, depth)))
            .map(|(name, depth)| (name.clone(), depth))
            .collect()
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
            let known: BTreeSet<String> = (0..at)
                .filter(|part| above(parts, *part, at))
                .flat_map(|part| told[part].iter())
                .chain(subject)
                .cloned()
                .collect();
            let values = own.iter().filter(|name| !is_entity(self.premises, name));
            values
                .flat_map(|value| {
                    let (by, _) =
                        self.chain(&known, &BTreeSet::from([value.clone()]), &BTreeSet::new());
                    let names = by.into_iter().map(|premise| &self.read[premise]);
                    names
                        .filter(|names| names.contains(value))
                        .flatten()
                        .filter(|name| *name != value && !known.contains(*name))
                        .cloned()
                        .collect::<Vec<_>>()
                })
                .collect()
        };
        shown.iter().enumerate().map(held).collect()
    }

    fn give_with(
        &self,
        parts: &[Part],
        shown: &[BTreeSet<String>],
        subject: &[String],
        once: &[BTreeSet<String>],
        goes: &[BTreeSet<String>],
    ) -> Vec<Reads> {
        let (told, through) = self.tells(parts, shown, subject, once);
        let held = self.held(parts, shown, subject, &told);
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
            known.retain(|name| !shown[at].contains(name));
            let mut tells: BTreeSet<String> = told[at].union(&once[at]).cloned().collect();
            tells.retain(|name| !known.contains(name));
            let inside = within(parts, at).into_iter().flat_map(|(part, far)| {
                let names = told[part].iter().chain(&held[part]);
                let names = names.chain(&through[part]);
                names.map(move |name| (name.clone(), far))
            });
            let mut inside = least(inside);
            inside.retain(|name, _| !known.contains(name) && !tells.contains(name));
            let goes = within(parts, at).into_iter().flat_map(|(part, far)| {
                let names = goes[part].iter();
                names.map(move |name| (name.clone(), far))
            });
            let mut goes = least(goes);
            goes.retain(|name, _| {
                !known.contains(name) && !tells.contains(name) && !inside.contains_key(name)
            });
            let line = Line {
                depth: part
                    .parent
                    .map(|parent| self.depth(parts, &given, parent))
                    .unwrap_or_default(),
                known,
                taken,
                had: had.unwrap_or_default(),
            };
            let shows = told[at].union(&held[at]).cloned().collect();
            let theirs = within(parts, at).into_iter();
            let theirs = theirs.flat_map(|(part, _)| told[part].iter().cloned());
            let theirs = theirs.collect();
            given.push(self.read(at, line, tells, &shows, (inside, goes), &theirs));
        }
        given
    }

    /// What part `at` reads, whose rows `tells` tells apart and which stands
    /// under `line`. `shows` is what a row shows and what holds that,
    /// `inside` what those inside it show or need and it does not, and what
    /// else they go through, with how far inside, and `theirs` what tells the
    /// rows of those apart.
    fn read(
        &self,
        at: usize,
        line: Line,
        tells: BTreeSet<String>,
        shows: &BTreeSet<String>,
        (mut inside, mut goes): (BTreeMap<String, usize>, BTreeMap<String, usize>),
        theirs: &BTreeSet<String>,
    ) -> Reads {
        let Line {
            depth,
            known,
            taken,
            had,
        } = &line;
        let settled = determined(known, self.premises, self.functional);
        // What it reads for parts inside, and does not show, is no end: a
        // way there would ask something of the row for them.
        let own: BTreeSet<String> = tells
            .iter()
            .filter(|name| shows.contains(*name) || !settled.contains(*name))
            .cloned()
            .collect();
        let ends = self.stops(&own);
        let above = {
            let mut above = self.stops(known);
            above.insert(Stop::Constant);
            above
        };
        let begins: BTreeSet<Stop<'a>> = above.difference(&ends).copied().collect();
        let stops: BTreeSet<Stop<'a>> = ends.union(&begins).copied().collect();
        // What a part inside goes through is its own too, but where that ties
        // this row to another thing, one that it shows or stands in.
        goes.retain(|name, _| {
            let name = self.of.get_key_value(name.as_str());
            name.is_none_or(|(name, _)| !self.ties_two(Stop::Name(name), &stops, known))
        });
        // What a part inside shows or hangs on is on no way of this one, as
        // long as the row it stands in holds it without.
        let mut within = by_place(&inside);
        // Nor what it reads for those inside.
        let lends: BTreeSet<String> = tells.difference(&own).cloned().collect();
        match within.first_mut() {
            Some(nearest) => nearest.extend(lends),
            None => within.push(lends),
        }
        // What they go through is given up beside what they show.
        within.extend(by_place(&goes));
        inside.extend(goes);
        let ties = |shut: &BTreeSet<String>| innermost(self.tied(&ends, &begins, depth, shut));
        let (mut given_up, taken_in) = self.given_up(&within, &ties);
        let rest: BTreeSet<String> = within.into_iter().skip(taken_in).flatten().collect();
        given_up.extend(self.shut(rest, &stops, &given_up, &ties));
        let shut = &given_up;
        // What holds a value that the rows above determine is this row's
        // where it goes through that itself.
        let others = inside.keys().filter(|name| {
            !settled.contains(*name) || theirs.contains(*name) || shut.contains(*name)
        });
        let others: BTreeSet<String> = others.cloned().collect();
        let is_shut = |stop: &Stop| matches!(stop, Stop::Name(name) if others.contains(*name));
        let mut premises = BTreeSet::new();
        let mut on_way: BTreeSet<String> = tells.clone();
        let mut seen: BTreeSet<Stop<'a>> = BTreeSet::new();
        // The ways: what stands between two ends, one of them the part's.
        let from_mine: BTreeSet<Stop<'a>> = ends
            .iter()
            .flat_map(|end| self.beside(*end, shut))
            .collect();
        for from in from_mine {
            if seen.contains(&from) {
                continue;
            }
            let (between, _) = self.piece(from, &stops, shut);
            for stop in &between {
                if !self.is_between(*stop, &stops, shut) {
                    continue;
                }
                match stop {
                    Stop::Premise(premise) => {
                        premises.insert(*premise);
                    }
                    Stop::Name(name) => {
                        on_way.insert(name.to_string());
                    }
                    Stop::Constant => {}
                }
            }
            seen.extend(between);
        }
        // What the ways name that the row determines, or the rows above, is
        // one value for it. A premise that ties such a one to another is a
        // check of the row.
        let from: BTreeSet<String> = known.union(&tells).cloned().collect();
        let follows: BTreeSet<String> = determined(&from, self.premises, self.functional)
            .difference(&from)
            .cloned()
            .collect();
        let elsewhere = if at == 0 { &others } else { shut };
        // What a way of its own goes through is no longer for those inside.
        let met: BTreeSet<&String> = premises
            .iter()
            .flat_map(|premise| &self.read[*premise])
            .filter(|name| follows.contains(*name))
            .chain(
                on_way
                    .iter()
                    .filter(|name| own.contains(*name) || !tells.contains(*name)),
            )
            .collect();
        // One that hangs on a single thing that the rows above determine is
        // no way of this part, but a condition asked there.
        let on: BTreeSet<Stop<'a>> = above.iter().copied().chain(self.stops(&on_way)).collect();
        let asked_there = |premise: usize| {
            let (_, met) = self.piece(Stop::Premise(premise), &on, &NONE);
            let mine = |name: &str| shows.contains(name) || tells.contains(name);
            let theirs = |stop: &Stop| matches!(stop, Stop::Name(name) if settled.contains(*name) && !mine(name));
            at > 0 && met.len() == 1 && met.iter().all(theirs)
        };
        for premise in (0..self.premises.len()).filter(|premise| self.binds[*premise]) {
            let names = &self.read[premise];
            let checks = names.len() > 1
                && names.iter().any(|name| met.contains(name))
                && !names.iter().any(|name| elsewhere.contains(name))
                && self.is_check(premise, &from)
                && !asked_there(premise);
            if checks {
                premises.insert(premise);
            }
        }
        // How it comes by those is read too.
        let named: BTreeSet<String> = premises
            .iter()
            .flat_map(|premise| &self.read[*premise])
            .filter(|name| follows.contains(*name))
            .chain(tells.iter().filter(|name| settled.contains(*name)))
            .cloned()
            .collect();
        let (by, through) = self.chain(known, &named, &others);
        premises.extend(by);
        on_way.extend(through);
        let mut has: BTreeSet<String> = known.union(&on_way).chain(had).cloned().collect();
        // What hangs on a way, or for the root on nothing: a condition, or
        // the way to what another part shows.
        let ways: BTreeSet<Stop<'a>> = above
            .iter()
            .copied()
            .chain(self.stops(&on_way))
            .chain(premises.iter().map(|premise| Stop::Premise(*premise)))
            .collect();
        // What hangs on what the rows above determine is asked there, but
        // on what this one shows, or asks something of, here.
        let mine = |name: &&String| shows.contains(*name) || tells.contains(*name);
        let asked_above = settled.iter().filter(|name| !mine(name));
        let settled_on = self.stops(&asked_above.cloned().collect());
        let hung: BTreeSet<Stop<'a>> = ways
            .iter()
            .filter(|stop| at == 0 || !above.contains(stop) && !settled_on.contains(stop))
            .copied()
            .collect();
        let mut seen: BTreeSet<usize> = BTreeSet::new();
        for premise in (0..self.premises.len()).filter(|premise| self.binds[*premise]) {
            if premises.contains(&premise) || !seen.insert(premise) {
                continue;
            }
            let (inside, met) = self.piece(Stop::Premise(premise), &ways, &NONE);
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
        for end in &ends {
            let Stop::Name(name) = end else { continue };
            let reads = |premise: &usize| self.read[*premise].iter().any(|read| read == name);
            if !premises.iter().chain(taken).any(reads) {
                premises.extend(self.of[name].iter().copied());
            }
        }
        // What a way's premise names beside the way, a value no one shows.
        for name in premises.iter().flat_map(|premise| &self.read[*premise]) {
            let loose = Stop::Name(name);
            if has.contains(name) || others.contains(name) {
                continue;
            }
            let (inside, _) = self.piece(loose, &ways, &NONE);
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
        // rows are what the line's premises leave open. So it does one that
        // names what the part shows and those give no value, an entry's key.
        let shows_one = |premise: &usize| {
            let names = &self.read[*premise];
            self.binds[*premise]
                && names
                    .iter()
                    .any(|name| own.contains(name) && !had.contains(name))
        };
        let own: BTreeSet<usize> = premises
            .iter()
            .filter(|premise| !taken.contains(premise) || shows_one(premise))
            .copied()
            .collect();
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

    /// The variables of `names` that a premise binds.
    fn stops(&self, names: &BTreeSet<String>) -> BTreeSet<Stop<'a>> {
        self.of
            .keys()
            .filter(|name| names.contains(**name))
            .map(|name| Stop::Name(name))
            .collect()
    }

    /// Whether the other premises determine from `from` all that premise
    /// `at` names.
    fn is_check(&self, at: usize, from: &BTreeSet<String>) -> bool {
        let mut others = self.premises.to_vec();
        others.remove(at);
        let settled = determined(from, &others, self.functional);
        self.read[at].iter().all(|name| settled.contains(name))
    }

    /// The premises that determine `names` from `from` in the fewest steps,
    /// all of them where several do, but none that names one of `others`
    /// where another does not, and what they go through.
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
            for (at, premise) in self.premises.iter().enumerate() {
                for name in fixes(premise, &settled, self.functional) {
                    if !settled.contains(&name) {
                        next.entry(name).or_default().push(at);
                    }
                }
            }
            if next.is_empty() {
                break;
            }
            for reads in next.values_mut() {
                let own = |at: &usize| !self.read[*at].iter().any(|name| others.contains(name));
                if reads.iter().any(own) {
                    reads.retain(own);
                }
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

    /// A variable that a condition needs, that the part it is about does not
    /// have and that the rows above determine, `?c` of `(unless (?c :c/hides*
    /// ?m))` beside `(?p :p/one ?c)`: it is had by the outermost part of a
    /// line that has all else the condition names. A list beside that shows
    /// it makes no difference. Each with its part.
    fn unnamed(
        &self,
        parts: &[Part],
        shown: &[BTreeSet<String>],
        subject: &[String],
        given: &[Reads],
    ) -> BTreeSet<(usize, String)> {
        let mut found = BTreeSet::new();
        for (premise, names) in self.read.iter().enumerate() {
            if self.binds[premise] {
                continue;
            }
            let reads = |at: usize| given[at].premises.contains(&premise);
            let anywhere = (0..parts.len()).any(reads);
            // A part stands after those above it.
            for (at, own) in given.iter().enumerate() {
                if (0..parts.len()).any(|part| above(parts, part, at) && reads(part)) {
                    continue;
                }
                let known = self.line(parts, subject, given, at);
                let settled = determined(&known, self.premises, self.functional);
                let named = |name: &&String| self.of.contains_key(name.as_str());
                let missing: Vec<&String> = names
                    .iter()
                    .filter(named)
                    .filter(|name| !own.has.contains(*name))
                    .collect();
                // It is about the part where it names something of its own,
                // and about the page where no list has all of it.
                let before = match parts[at].parent {
                    Some(parent) => determined(
                        &self.line(parts, subject, given, parent),
                        self.premises,
                        self.functional,
                    ),
                    None => settled.clone(),
                };
                let about = names
                    .iter()
                    .any(|name| own.has.contains(name) && !before.contains(name));
                let hidden = || {
                    missing
                        .iter()
                        .all(|name| !shown.iter().any(|shown| shown.contains(*name)))
                };
                if !missing.is_empty()
                    && missing.iter().all(|name| settled.contains(*name))
                    && (about || !anywhere && hidden())
                {
                    found.extend(missing.iter().map(|name| (at, name.to_string())));
                    break;
                }
            }
        }
        found
    }

    /// What a condition that no part reads hangs on, `?c` of `(?c :c/open _)`
    /// beside `(?p :p/one ?c)`, where a list goes through that: it is asked
    /// by the outermost part whose rows determine it, unless one inside shows
    /// what it leads to. Each with its part.
    fn unasked(
        &self,
        parts: &[Part],
        shown: &[BTreeSet<String>],
        subject: &[String],
        once: &[BTreeSet<String>],
        given: &[Reads],
    ) -> BTreeSet<(usize, String)> {
        let (told, _) = self.tells(parts, shown, subject, once);
        let held = self.held(parts, shown, subject, &told);
        let had: BTreeSet<String> = given
            .iter()
            .flat_map(|reads| reads.on_way.iter().chain(&reads.tells))
            .chain(told.iter().flatten())
            .cloned()
            .collect();
        let ways = self.stops(&had);
        let mut all = ways.clone();
        all.extend(self.stops(&subject.iter().cloned().collect()));
        all.insert(Stop::Constant);
        let mut found = BTreeSet::new();
        for premise in 0..self.premises.len() {
            let binds = self.binds[premise];
            let by = |at: &usize| given[*at].premises.contains(&premise);
            let read: Vec<usize> = (0..parts.len()).filter(by).collect();
            // `unless` and a comparison hang on all that they name.
            let named = self.read[premise].iter().map(String::as_str);
            let met = match binds {
                true => self.piece(Stop::Premise(premise), &ways, &NONE).1,
                false => named
                    .filter_map(|name| self.of.get_key_value(name))
                    .map(|(name, _)| Stop::Name(name))
                    .collect(),
            };
            let names: BTreeSet<&str> = met
                .iter()
                .filter_map(|stop| match stop {
                    Stop::Name(name) => Some(*name),
                    _ => None,
                })
                .collect();
            // What leads on from one thing to nothing a list shows is about
            // that thing, and a list that reads it reads it for want of a
            // part further out that determines it.
            let about_one = || {
                let (_, met) = self.piece(Stop::Premise(premise), &all, &NONE);
                met.len() == 1
            };
            if names.is_empty() || binds && !read.is_empty() && !about_one() {
                continue;
            }
            // A part stands after those above it.
            let asks = (0..parts.len()).find(|at| {
                if binds
                    && !read
                        .iter()
                        .all(|part| part != at && above(parts, *at, *part))
                {
                    return false;
                }
                let known = self.line(parts, subject, given, *at);
                // What it determines, but by way of what those inside show.
                let mut inner = BTreeSet::new();
                for (part, _) in within(parts, *at) {
                    inner.extend(told[part].iter().chain(&held[part]));
                }
                let open = |other: &usize| {
                    let mut names = self.read[*other].iter();
                    !names.any(|name| inner.contains(name) && !known.contains(name))
                };
                let others = (0..self.premises.len()).filter(open);
                let others: Vec<Syntax> =
                    others.map(|other| self.premises[other].clone()).collect();
                let settled = determined(&known, &others, self.functional);
                names.iter().all(|name| settled.contains(*name))
                    && !names.iter().all(|name| known.contains(*name))
            });
            if let Some(at) = asks {
                found.extend(names.into_iter().map(|name| (at, name.to_string())));
            }
        }
        found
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

    /// What the page goes by where nothing but its lists reads its subject,
    /// `?c` of `(?app :app/channel ?c)` for a page of the channel's messages:
    /// the nearest of what it determines and they go through. A page is there
    /// for each subject its own premises find.
    fn nearest(
        &self,
        parts: &[Part],
        shown: &[BTreeSet<String>],
        subject: &[String],
        given: &[Reads],
    ) -> BTreeSet<(usize, String)> {
        let known: BTreeSet<String> = subject.iter().cloned().collect();
        if parts.len() == 1 || known.is_empty() || !given[0].premises.is_empty() {
            return BTreeSet::new();
        }
        let on_way: BTreeSet<&String> = given.iter().flat_map(|reads| &reads.on_way).collect();
        let settled = determined(&known, self.premises, self.functional);
        let near = reach(0, &known, self.read, &BTreeMap::new());
        let own = |name: &&String| {
            let hidden = !shown.iter().any(|shown| shown.contains(*name));
            hidden && settled.contains(*name) && !known.contains(*name)
        };
        let of: Vec<&String> = on_way.into_iter().filter(own).collect();
        let least = of.iter().filter_map(|name| near.get(*name)).min();
        of.iter()
            .filter(|name| near.get(**name) == least)
            .map(|name| (0, name.to_string()))
            .collect()
    }
}
