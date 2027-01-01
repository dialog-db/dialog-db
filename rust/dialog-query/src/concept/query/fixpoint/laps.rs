//! Tells a recursion that counts round a loop without end from its first
//! laps.
//!
//! The limits of [`growth`](super::super::growth) stop such a recursion once
//! it made very many rows. That a rule is to be stopped shows long before,
//! where all it does with the number it reads is to add to it, or take from
//! it ([`adds`]): what it reads beside the number leads from one place to
//! another whatever the number is, and adds the same to it each time. So where
//! such steps lead from a place back to it, and what they add comes to more
//! than nothing, or less, they lead round again from there, to another row
//! each time, until the limits stop them. That is looked for here
//! ([`Laps`]), and found, the recursion is stopped as they would stop it: the
//! same rules are left out, and the same is answered, only sooner.
//!
//! A number may be compared, too: what holds of two numbers compared with the
//! same holds of all between them, so it is asked of the numbers the limits
//! would stop it at. What cannot be told so is left to the limits: a rule that
//! compares the number with several it reads, or makes a value of it otherwise.

use super::*;
use crate::constraint::Constraint;
use crate::formula::query::FormulaQuery;
use crate::pattern::Pattern;
use crate::session::dependencies::components;
use std::collections::hash_map::{self, DefaultHasher};
use std::hash::{Hash as _, Hasher as _};

/// A rule of a member of the recursion, and which of its reads of it.
type Reading = Occurrence;

/// How many rows are found at places that had one before the steps are noted.
const AGAIN: usize = 16;

/// How far from nothing a number may be for its sums to be sure to have a
/// value.
const FAR: i128 = 1 << 100;

/// The operands that grow of each member, in one order.
type Grown = BTreeMap<Entity, Vec<Arc<str>>>;

/// What a rule asks of the number it adds to.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Asks {
    /// Nothing, or how it compares with numbers the rule names: the same of
    /// each row it reads.
    Alike,
    /// How it compares with a number read for the row.
    Apart,
}

/// Whether all `split`, a rule of `member`, does with what grows of the rows
/// it reads at `index` is to add to it: each number that grows of what it
/// concludes is that of the row, in the order of `grown`, with something added
/// or taken away that does not depend on it, and nothing else is asked of it
/// but how it compares with others. `None` where it is not.
///
/// It may compare with one number it reads, not with several: a thing may
/// have more than one of those, and two of them each let through some
/// numbers, but none between.
fn adds(member: &Member, split: &SplitRule, index: usize, grown: &Grown) -> Option<Asks> {
    let node = ProgramAnalysis::node(&member.descriptor);
    let (from, to) = (grown.get(&split.reads[index])?, grown.get(&node)?);
    if from.len() != to.len() {
        return None;
    }
    let read = &split.occurrences[index].terms;
    // Each variable that holds one of the numbers, with something added.
    let mut holds: BTreeMap<String, usize> = BTreeMap::new();
    for (at, operand) in from.iter().enumerate() {
        let name = read.get(operand)?.name()?;
        if holds.insert(name.to_string(), at).is_some() {
            return None;
        }
    }
    let mut others: Vec<&Premise> = split.base.iter().collect();
    // What is added.
    let mut added: Vec<String> = Vec::new();
    while let Some((at, sum)) = others.iter().enumerate().find_map(|(at, premise)| {
        let sum = sum(premise, &holds)?;
        Some((at, sum))
    }) {
        others.swap_remove(at);
        added.extend(sum.with);
        holds.insert(sum.is, sum.of);
    }
    let asked = |terms: &Parameters| {
        let mut names = terms.leaves().filter_map(Term::name);
        names.any(|name| holds.contains_key(name))
    };
    let beside = read
        .addressed()
        .into_iter()
        .filter(|(operand, _)| !from.iter().any(|grows| **grows == **operand))
        .filter_map(|(_, term)| term.name())
        .any(|name| holds.contains_key(name));
    let mut siblings = split.occurrences.iter().enumerate();
    if beside
        || added.iter().any(|name| holds.contains_key(name))
        || siblings.any(|(sibling, read)| sibling != index && asked(&read.terms))
    {
        return None;
    }
    let mut compares = false;
    let mut asks = Asks::Alike;
    for premise in others {
        if !asked(&premise.parameters()) {
            continue;
        }
        match (compared(premise, &holds)?, asks) {
            (Term::Constant(_), _) => {}
            (Term::Variable { .. }, Asks::Alike) => asks = Asks::Apart,
            (Term::Variable { .. }, Asks::Apart) => return None,
        }
        compares = true;
    }
    // Of several numbers one may be let through where another is not yet.
    if compares && from.len() > 1 {
        return None;
    }
    let mut operands = member.descriptor.operands();
    let concludes = operands.all(|operand| {
        holds.get(&operand) == to.iter().position(|grows| **grows == *operand).as_ref()
    });
    concludes.then_some(asks)
}

/// What `premise` compares a number held with, if that is all it does.
fn compared<'p>(premise: &'p Premise, holds: &BTreeMap<String, usize>) -> Option<&'p Term<Any>> {
    let Premise::Assert(Proposition::Constraint(constraint)) = premise else {
        return None;
    };
    let (one, other) = match constraint {
        Constraint::LessThan(than) => (&than.of, &than.with),
        Constraint::AtMost(than) => (&than.of, &than.with),
        Constraint::GreaterThan(than) => (&than.of, &than.with),
        Constraint::AtLeast(than) => (&than.of, &than.with),
        _ => return None,
    };
    let held = |term: &Term<Any>| term.name().is_some_and(|name| holds.contains_key(name));
    match (held(one), held(other)) {
        (true, false) => Some(other),
        (false, true) => Some(one),
        _ => None,
    }
}

/// A premise that adds `with` to a number held, takes it away, or passes the
/// number on.
struct Sum {
    /// Which number.
    of: usize,
    /// The variable added, if it is one.
    with: Option<String>,
    /// The variable the sum is in.
    is: String,
}

fn sum(premise: &Premise, holds: &BTreeMap<String, usize>) -> Option<Sum> {
    if let Premise::Assert(Proposition::Constraint(Constraint::Equality(equal))) = premise {
        let (Pattern::Term(one), Pattern::Term(other)) = (&equal.this, &equal.is) else {
            return None;
        };
        let (one, other) = (one.name()?, other.name()?);
        let (of, is) = match (holds.get(one), holds.get(other)) {
            (Some(of), None) => (*of, other),
            (None, Some(of)) => (*of, one),
            _ => return None,
        };
        let (with, is) = (None, is.to_string());
        return Some(Sum { of, with, is });
    }
    let Premise::Assert(Proposition::Formula(formula)) = premise else {
        return None;
    };
    let terms = formula.parameters();
    let held = |cell: &str| holds.get(terms.get(cell)?.name()?).copied();
    let (of, with) = match formula {
        FormulaQuery::Sum(_) => match (held("of"), held("with")) {
            (Some(of), None) => (of, "with"),
            (None, Some(of)) => (of, "of"),
            _ => return None,
        },
        FormulaQuery::Difference(_) if held("subtract").is_none() => (held("of")?, "subtract"),
        _ => return None,
    };
    let is = terms.get("is")?.name()?.to_string();
    if holds.contains_key(&is) {
        return None;
    }
    let with = terms.get(with)?.name().map(str::to_string);
    Some(Sum { of, with, is })
}

/// A number a row holds.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Number {
    Whole(i128),
    Float(f64),
}

impl Number {
    fn of(value: &Value) -> Option<Number> {
        let number = match value {
            Value::UnsignedInt(number) => Number::Whole(i128::try_from(*number).ok()?),
            Value::SignedInt(number) => Number::Whole(*number),
            Value::Float(number) => Number::Float(*number),
            _ => return None,
        };
        match number {
            Number::Whole(whole) if !(-FAR..=FAR).contains(&whole) => None,
            Number::Float(float) if !float.is_finite() => None,
            number => Some(number),
        }
    }

    fn value(self) -> Value {
        match self {
            Number::Whole(whole) => match u128::try_from(whole) {
                Ok(natural) => Value::UnsignedInt(natural),
                Err(_) => Value::SignedInt(whole),
            },
            Number::Float(float) => Value::Float(float),
        }
    }

    fn float(self) -> f64 {
        match self {
            Number::Whole(whole) => whole as f64,
            Number::Float(float) => float,
        }
    }

    /// The two put together by `whole` or `float`: whole where both are.
    fn with(
        self,
        other: Number,
        whole: fn(i128, i128) -> i128,
        float: fn(f64, f64) -> f64,
    ) -> Self {
        match (self, other) {
            (Number::Whole(one), Number::Whole(other)) => Number::Whole(whole(one, other)),
            (one, other) => Number::Float(float(one.float(), other.float())),
        }
    }

    fn plus(self, other: Number) -> Self {
        self.with(other, i128::saturating_add, |one, other| one + other)
    }

    fn less(self, other: Number) -> Self {
        self.with(other, i128::saturating_sub, |one, other| one - other)
    }

    fn times(self, times: usize) -> Self {
        let times = Number::Whole(times as i128);
        self.with(times, i128::saturating_mul, |one, other| one * other)
    }

    fn above(self, other: Number) -> bool {
        match (self, other) {
            (Number::Whole(one), Number::Whole(other)) => one > other,
            (one, other) => one.float() > other.float(),
        }
    }
}

const NOTHING: Number = Number::Whole(0);

/// A step from one place to another.
struct Lead {
    from: Answer,
    /// The place it leads to.
    to: Vec<u8>,
    reading: Reading,
    /// What each number was.
    held: Vec<Number>,
    /// What was added to each.
    added: Vec<Number>,
}

/// What is done as rows are found.
enum Pace {
    /// Rows at places that had one before are counted.
    Watching,
    /// The steps are noted, until so many rows are held.
    Noting(usize),
}

/// The laps of a recursion, looked for while its rounds go on.
pub(super) struct Laps {
    grown: Grown,
    readings: BTreeMap<Reading, Asks>,
    pace: Pace,
    seen: HashSet<u64>,
    again: usize,
    places: HashMap<(Entity, Vec<u8>), usize>,
    leads: HashMap<(usize, usize, Reading), Lead>,
}

impl Laps {
    /// `None` where no rule of `members` only adds to what it reads, or not
    /// every premise finds what the rules conclude.
    pub(super) fn of(members: &BTreeMap<Entity, Member>) -> Option<Self> {
        let counting = counting(members);
        if counting.growing.is_empty() || !counting.finds.0.is_empty() {
            return None;
        }
        let grown: Grown = counting
            .growing
            .into_iter()
            .map(|(member, operands)| (member, operands.into_iter().collect()))
            .collect();
        let mut readings = BTreeMap::new();
        for (node, member) in members {
            for (rule, split) in member.rules.iter().enumerate() {
                for index in 0..split.occurrences.len() {
                    if let Some(asks) = adds(member, split, index, &grown) {
                        readings.insert((node.clone(), rule, index), asks);
                    }
                }
            }
        }
        (!readings.is_empty()).then(|| Laps {
            grown,
            readings,
            pace: Pace::Watching,
            seen: HashSet::new(),
            again: 0,
            places: HashMap::new(),
            leads: HashMap::new(),
        })
    }

    /// `row` of `concept` without what grows of it.
    fn place(&self, concept: &Entity, row: &Row) -> Option<Vec<u8>> {
        let grown = self.grown.get(concept)?;
        let stays = |(operand, _): &(&str, &Value)| !grown.iter().any(|grows| **grows == **operand);
        Some(key_of(row.iter().filter(stays)))
    }

    fn numbers(&self, concept: &Entity, row: &Row) -> Option<Vec<Number>> {
        let grown = self.grown.get(concept)?;
        grown
            .iter()
            .map(|operand| Number::of(row.get(operand)?))
            .collect()
    }

    /// Whether the steps of `reading` are noted.
    pub(super) fn notes(&self, reading: &Reading) -> bool {
        matches!(self.pace, Pace::Noting(_)) && self.readings.contains_key(reading)
    }

    /// Notes that `reading` led from `from` to `to`.
    fn note(&mut self, read: &Entity, reading: &Reading, from: &Answer, to: &Row) {
        let Some(places) = self.place(read, &from.row).zip(self.place(&reading.0, to)) else {
            return;
        };
        let ends = [(read.clone(), places.0), (reading.0.clone(), places.1)];
        let lands = ends[1].1.clone();
        let [start, end] = ends.map(|place| {
            let new = self.places.len();
            *self.places.entry(place).or_insert(new)
        });
        let key = (start, end, reading.clone());
        if self.leads.contains_key(&key) {
            return;
        }
        let numbers = self
            .numbers(read, &from.row)
            .zip(self.numbers(&reading.0, to));
        let Some((held, given)) = numbers else {
            return;
        };
        let added = held
            .iter()
            .zip(given)
            .map(|(held, given)| given.less(*held));
        let lead = Lead {
            from: from.clone(),
            to: lands,
            reading: reading.clone(),
            added: added.collect(),
            held,
        };
        self.leads.insert(key, lead);
    }

    /// The row `trial` reads: the one its step was seen with, holding the
    /// other numbers.
    pub(super) fn asks(&self, read: &Entity, trial: &Trial) -> Answer {
        let mut from = trial.from.clone();
        for (operand, number) in self.grown[read].iter().zip(&trial.held) {
            if let Some(value) = from.row.get_mut(operand) {
                *value = number.value();
            }
        }
        from
    }

    /// Looks at a round over: the laps to try where some were found.
    pub(super) fn round(&mut self, table: &InMemoryAnswerTable) -> Vec<Lap> {
        match self.pace {
            Pace::Watching => {
                for concept in self.grown.keys() {
                    for Held { first, .. } in table
                        .delta
                        .get(concept)
                        .into_iter()
                        .flat_map(BTreeMap::values)
                    {
                        let mut hasher = DefaultHasher::new();
                        (concept, self.place(concept, &first.row)).hash(&mut hasher);
                        if !self.seen.insert(hasher.finish()) {
                            self.again += 1;
                        }
                    }
                }
                if self.again >= AGAIN {
                    self.seen = HashSet::new();
                    self.pace = Pace::Noting(table.held() * 2);
                }
                Vec::new()
            }
            Pace::Noting(until) if table.held() >= until => {
                self.pace = Pace::Noting(table.held() * 2);
                laps(self.places.len(), &self.leads, &self.readings)
            }
            _ => Vec::new(),
        }
    }
}

/// Steps that lead round without end, if the rules take the numbers far on as
/// they took those they were seen with.
pub(super) struct Lap {
    trials: Vec<Trial>,
}

/// A step to try with other numbers than it was seen with.
pub(super) struct Trial {
    pub(super) reading: Reading,
    /// The row to read.
    pub(super) from: Answer,
    /// The place it has to lead to.
    to: Vec<u8>,
    held: Vec<Number>,
    added: Vec<Number>,
}

impl Lap {
    /// At least one, the step that adds most first.
    pub(super) fn trials(&self) -> &[Trial] {
        &self.trials
    }
}

impl Trial {
    /// Whether `to` is what the step has to lead to: whole numbers with the
    /// same added, others above or below what they were as before.
    fn holds(&self, laps: &Laps, to: &Row) -> bool {
        let concept = &self.reading.0;
        let there = laps.place(concept, to).as_ref() == Some(&self.to);
        let numbers = laps.numbers(concept, to).filter(|_| there);
        numbers.is_some_and(|numbers| {
            let mut each = numbers.into_iter().zip(self.held.iter().zip(&self.added));
            each.all(|(given, (held, added))| match (given, held, added) {
                (Number::Whole(_), Number::Whole(_), Number::Whole(_)) => {
                    given == held.plus(*added)
                }
                _ => {
                    given.above(*held) == added.above(NOTHING)
                        && held.above(given) == NOTHING.above(*added)
                }
            })
        })
    }
}

/// What is told where each row a rule is fired for leads.
pub(super) enum Noted<'n> {
    /// The laps, of each step of the rule.
    Steps(&'n mut Laps, &'n Reading),
    /// Which of the trials hold, one for each row.
    Trials(&'n Laps, &'n [&'n Trial], &'n mut [bool]),
}

impl Noted<'_> {
    /// Tells that `from`, the row at `at` and one of `read`, led to `to`.
    pub(super) fn leads(&mut self, read: &Entity, (at, from): (usize, &Answer), to: &Row) {
        match self {
            Noted::Steps(laps, reading) => laps.note(read, reading, from, to),
            Noted::Trials(laps, trials, held) => held[at] = held[at] || trials[at].holds(laps, to),
        }
    }
}

/// A step, with the places it leads from and to.
type Step<'l> = (usize, usize, &'l Lead);

/// The laps among `leads`, between so many `places`.
fn laps(
    places: usize,
    leads: &HashMap<(usize, usize, Reading), Lead>,
    readings: &BTreeMap<Reading, Asks>,
) -> Vec<Lap> {
    // In one order, so that a read does the same each time.
    let mut leads: Vec<_> = leads.iter().collect();
    leads.sort_by_key(|(step, _)| *step);
    let leads: Vec<Step<'_>> = leads
        .into_iter()
        .map(|((from, to, _), lead)| (*from, *to, lead))
        .collect();
    let numbers = leads.iter().map(|(.., lead)| lead.added.len()).max();
    let mut found = Vec::new();
    for number in 0..numbers.unwrap_or(0) {
        let added = |lead: &Lead| lead.added.get(number).copied().unwrap_or(NOTHING);
        // Steps of which none takes away come to more once one adds, and the
        // other way round.
        let ways: [fn(Number) -> bool; 2] =
            [|added| added.above(NOTHING), |added| NOTHING.above(added)];
        let mut one_way = false;
        for (way, other) in [(ways[0], ways[1]), (ways[1], ways[0])] {
            for round in rounds_of(places, &leads, |lead| !other(added(lead))) {
                let moves = round
                    .iter()
                    .map(|(.., lead)| lead)
                    .filter(|lead| way(added(lead)));
                let most = moves.max_by(|one, other| {
                    let sizes = [one, other].map(|lead| added(lead).float().abs());
                    sizes[0].total_cmp(&sizes[1])
                });
                if let Some(most) = most {
                    one_way = true;
                    found.extend(lap(&round, most, readings));
                }
            }
        }
        if one_way {
            continue;
        }
        // Whole numbers added and taken away come to nothing on every way
        // round only where each place is some distance from the first.
        for round in rounds_of(places, &leads, |_| true) {
            if let Some(off) = off(&round, added) {
                found.extend(lap(&round, off, readings));
            }
        }
    }
    found
}

/// The steps among `leads` that `counts`, by the places that all lead to each
/// other by them.
fn rounds_of<'s, 'l>(
    places: usize,
    leads: &'s [Step<'l>],
    counts: impl Fn(&Lead) -> bool,
) -> Vec<Vec<&'s Step<'l>>> {
    let mut next = vec![Vec::new(); places];
    for (from, to, lead) in leads {
        if counts(lead) {
            next[*from].push(*to);
        }
    }
    let round = components(&next);
    let mut rounds: BTreeMap<usize, Vec<&Step<'_>>> = BTreeMap::new();
    for step in leads {
        let (from, to, lead) = step;
        if counts(lead) && round[*from] == round[*to] {
            rounds.entry(round[*from]).or_default().push(step);
        }
    }
    rounds.into_values().collect()
}

/// A step of `round` that leads to a place at another distance than another
/// way there does.
fn off<'l>(round: &[&Step<'l>], added: impl Fn(&Lead) -> Number) -> Option<&'l Lead> {
    let mut next: BTreeMap<usize, Vec<(usize, i128, usize)>> = BTreeMap::new();
    for (at, (from, to, lead)) in round.iter().enumerate() {
        let Number::Whole(added) = added(lead) else {
            return None;
        };
        next.entry(*from).or_default().push((*to, added, at));
    }
    let first = *next.keys().next()?;
    let mut far = HashMap::from([(first, 0i128)]);
    let mut ahead = vec![first];
    while let Some(from) = ahead.pop() {
        let begun = far[&from];
        for (to, added, step) in next.get(&from).into_iter().flatten() {
            let there = begun.saturating_add(*added);
            match far.entry(*to) {
                hash_map::Entry::Vacant(place) => {
                    place.insert(there);
                    ahead.push(*to);
                }
                hash_map::Entry::Occupied(known) if *known.get() != there => {
                    return Some(round[*step].2);
                }
                hash_map::Entry::Occupied(_) => {}
            }
        }
    }
    None
}

/// The laps round the steps of `round`: each rule of them is tried with the
/// numbers it would be asked for when the limits stop it, one that asks
/// something else of each row ([`Asks::Apart`]) at each step.
/// `None` where those are too far from nothing.
fn lap(round: &[&Step<'_>], most: &Lead, readings: &BTreeMap<Reading, Asks>) -> Option<Lap> {
    let laps = most_at_one_place() + 2;
    let numbers = most.held.len();
    let mut highest = Vec::with_capacity(numbers);
    let mut lowest = Vec::with_capacity(numbers);
    let mut falls = false;
    for (number, first) in most.held.iter().enumerate() {
        let mut ends = (*first, *first);
        let mut moves = (NOTHING, NOTHING);
        for (.., lead) in round {
            let (held, added) = (*lead.held.get(number)?, *lead.added.get(number)?);
            for value in [held, held.plus(added)] {
                if ends.0.above(value) {
                    ends.0 = value;
                }
                if value.above(ends.1) {
                    ends.1 = value;
                }
            }
            match NOTHING.above(added) {
                true => moves.0 = moves.0.plus(added),
                false => moves.1 = moves.1.plus(added),
            }
        }
        falls |= NOTHING.above(moves.0);
        lowest.push(Number::of(&ends.0.plus(moves.0.times(laps)).value())?);
        highest.push(Number::of(&ends.1.plus(moves.1.times(laps)).value())?);
    }
    let mut tried = BTreeSet::new();
    let steps = iter::once(most)
        .chain(round.iter().map(|(.., lead)| *lead))
        .filter(|lead| {
            tried.insert(&lead.reading) || readings.get(&lead.reading) == Some(&Asks::Apart)
        });
    let ends = iter::once(highest).chain(falls.then_some(lowest));
    let ends: Vec<Vec<Number>> = ends.collect();
    let mut trials = Vec::new();
    for lead in steps {
        for end in &ends {
            trials.push(Trial {
                reading: lead.reading.clone(),
                from: lead.from.clone(),
                to: lead.to.clone(),
                held: end.clone(),
                added: lead.added.clone(),
            });
        }
    }
    Some(Lap { trials })
}

#[cfg(test)]
mod tests;
