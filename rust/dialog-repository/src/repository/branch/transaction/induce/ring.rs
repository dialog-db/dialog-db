//! Which rule is set aside where firings do not settle.
//!
//! Two rules that undo one another fire for ever, and a commit ends that by
//! leaving one of them out. Replicas that hold the same rules have to leave
//! out the same one: each otherwise keeps what the other's rule undoes, and
//! every sync rewrites the value. So the choice looks at the rules and at when
//! each was installed ([`Installed`]), and not at what fired first, at which
//! value arrived or at how many rounds had run. Of the rules of a cycle the
//! last one installed goes without which the others come to rest ([`ends`]),
//! and between rules of one revision the greater identity.
//!
//! Which rules those are is read off what fired ([`Firing`]): in the later half
//! of the rounds, each match that changed something is noted with the facts it
//! rests on and those it changed, and leads to each match that reads what it
//! wrote. The ones that lead back to themselves are the cycle. It is the same
//! one wherever the rounds entered it, so a replica that starts from another
//! value of it leaves out the same rule. Where the rules have two cycles and
//! the values of two replicas lead into one each, each breaks its own.
//!
//! A rule may follow a cycle and write its relation, on another entity: one
//! that copies the tag of a page to the next. Nothing leads from there back to
//! the page, so it is on no cycle, and stays. It is on one where the page it
//! writes to turns, as it puts the tag back each time. But the page turns
//! without it too, so another rule goes.
//!
//! Rounds that make a new entity each time, or walk over more of them than were
//! noted, lead back to none. Then the rules are asked and not the matches
//! ([`Link`]): those that by what each writes and reads lead to one another.
//!
//! A rule that only reads what a cycle writes is on no cycle, and stays. So,
//! at first, does each cycle that another one feeds: an effect that puts back
//! what its `unless` looks for reads what it writes, and looks like a cycle by
//! itself where a value it follows turns. The rounds run again without the
//! rule set aside, and a cycle that goes on by itself is found then.

use dialog_common::{Arrange as _, Gather as _};
use std::collections::{BTreeMap, BTreeSet, HashMap};

use dialog_corpus::{Entity, Instruction, Value};
use dialog_query::InductiveRule;
use dialog_query::concept::query::Installed;
use dialog_query::rule::statement::Reach;
use dialog_query::rule::write::Write;

use super::trigger::Trigger;
use super::{MAX_ROUNDS, Named, PremiseReach, SOURCE, premise_reach};
use crate::{CommitError, Divergence};

/// How a report begins of a rule set aside because its firings did not settle.
/// Such a report is of the rules of its cycle, and is taken back once one of
/// them is withdrawn.
const UNSETTLED: &str = "did not settle within";

/// A fact a match rests on: that a relation holds a value, or, under `unless`,
/// that it doesn't. `of` and `is` are given where the match says them.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) struct Rests {
    pub(super) the: Reach,
    pub(super) of: Option<Entity>,
    pub(super) is: Option<Value>,
    pub(super) unless: bool,
}

/// How a match changes a cell.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(super) enum Does {
    /// It takes the value out.
    Retracts,
    /// It adds the value, which takes out any other: the cell holds one.
    Replaces,
    /// It adds the value beside the others.
    Adds,
}

/// A change a match made.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) struct Moved {
    pub(super) the: Reach,
    pub(super) of: Entity,
    pub(super) is: Value,
    pub(super) does: Does,
}

/// A match that changed something: the rule, what the match rests on and what
/// it changed.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) struct Firing {
    pub(super) rule: Entity,
    pub(super) reads: Vec<Rests>,
    pub(super) writes: Vec<Moved>,
}

/// The rules that derived something in a run, each with the round it last did
/// and the lines whose index names it.
#[derive(Default)]
pub(super) struct Firings {
    last: BTreeMap<Entity, (u32, Named)>,
    /// The matches of the later rounds, each with the last it was of.
    turns: HashMap<Firing, u32>,
}

impl Firings {
    /// Note that `rule` derived in `round`.
    pub(super) fn note(&mut self, rule: &Entity, round: u32, named: &Named) {
        match self.last.get_mut(rule) {
            Some((last, _)) => *last = round,
            None => {
                self.last.insert(rule.clone(), (round, named.clone()));
            }
        }
    }

    /// Whether the matches of `round` are to be noted: a run whose rounds
    /// settle seldom comes to one.
    pub(super) fn notes(&self, round: u32) -> bool {
        round > self.bound() / 2
    }

    /// Note that a match of `round` was `turn`.
    pub(super) fn turned(&mut self, round: u32, turn: Firing) {
        self.turns.insert(turn, round);
    }

    /// Forget what fired.
    pub(super) fn clear(&mut self) {
        self.last.clear();
        self.turns.clear();
    }

    /// The round a run may reach: [`MAX_ROUNDS`], and more where more than
    /// half as many rules derive. Rules on no cycle settle in as many
    /// rounds as there are rules, so a run that goes past this has a cycle,
    /// and has gone round one that each rule derives in once.
    pub(super) fn bound(&self) -> u32 {
        let rules = u32::try_from(self.last.len()).unwrap_or(u32::MAX / 2);
        MAX_ROUNDS.max(rules.saturating_mul(2))
    }

    /// The rules that derived once what leads into a cycle had: past as many
    /// rounds as there are rules.
    pub(super) fn turning(&self) -> Vec<(&Entity, &Named)> {
        let lead = u32::try_from(self.last.len()).unwrap_or(u32::MAX);
        let turning = self.last.iter().filter(|(_, (last, _))| *last > lead);
        turning.map(|(rule, (_, named))| (rule, named)).collect()
    }

    /// The matches noted once the rounds were past half of those they may run.
    pub(super) fn turns(&self) -> Vec<&Firing> {
        let turns = self.turns.iter().filter(|(_, last)| self.notes(**last));
        turns.map(|(turn, _)| turn).collect()
    }

    /// The rules that derived in `round`, and in none after it.
    pub(super) fn ended_in(&self, round: u32) -> Vec<Entity> {
        let ended = self.last.iter().filter(|(_, (last, _))| *last == round);
        ended.map(|(rule, _)| rule.clone()).collect()
    }
}

/// What a rule can move.
pub(super) struct Moves {
    retracted: BTreeSet<Reach>,
    asserted: BTreeSet<Reach>,
    /// What deductive rules conclude from those.
    pub(super) derived: BTreeSet<Reach>,
}

impl Moves {
    /// What `rule` writes, with nothing derived from it yet.
    pub(super) fn of(rule: &InductiveRule) -> Self {
        let writes = rule.writes();
        let reaches = |writes: &[Write]| -> BTreeSet<Reach> {
            writes.iter().map(|write| Reach::of(write.the())).collect()
        };
        Self {
            retracted: reaches(&writes.retract),
            asserted: reaches(&writes.assert),
            derived: BTreeSet::new(),
        }
    }

    /// What the rule itself writes.
    pub(super) fn concluded(&self) -> BTreeSet<Reach> {
        self.retracted.union(&self.asserted).cloned().collect()
    }
}

/// A rule that derived, by what of it can wake another.
pub(super) struct Link {
    pub(super) rule: Entity,
    pub(super) installed: Installed,
    moves: Moves,
    wakes: Wakes,
}

/// What fires a rule.
enum Wakes {
    /// An effect: its trigger, and what lifts a guard of it.
    Trigger(Trigger),
    /// Any of its premises.
    Premises(PremiseReach),
}

impl Link {
    pub(super) fn new(
        rule: Entity,
        installed: Installed,
        body: &InductiveRule,
        moves: Moves,
    ) -> Self {
        let wakes = match Trigger::of(body) {
            Some(trigger) => Wakes::Trigger(trigger),
            None => Wakes::Premises(premise_reach(body)),
        };
        Self {
            rule,
            installed,
            moves,
            wakes,
        }
    }

    /// Whether a change of `read`, which a match of this rule read, can fire
    /// it: not where it is an effect's circumstance.
    fn woken_by(&self, read: &Reach) -> bool {
        match &self.wakes {
            Wakes::Trigger(trigger) => trigger.minds(read),
            Wakes::Premises(_) => true,
        }
    }

    /// Whether what this rule derives can fire `other`.
    fn fires(&self, other: &Link) -> bool {
        let Moves {
            retracted,
            asserted,
            derived,
        } = &self.moves;
        let all = [retracted, asserted, derived];
        match &other.wakes {
            Wakes::Trigger(trigger) => {
                all.iter().any(|moved| trigger.derived(moved))
                    || trigger.may_lift(retracted, asserted, derived)
            }
            Wakes::Premises(PremiseReach {
                positive,
                unless,
                direct,
            }) => {
                let mut reads = positive.iter().chain(unless).chain(direct);
                let moved = all.into_iter().flatten();
                reads.any(|read| moved.clone().any(|moved| read.overlaps(moved)))
            }
        }
    }
}

/// A rule to set aside, and the others of its cycle.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Broken {
    pub(super) rule: Entity,
    pub(super) installed: Installed,
    pub(super) beside: Vec<Entity>,
}

/// The rule to set aside of each cycle that no other feeds: of the matches
/// `turns`, or of the rules `links` where no match leads back to itself.
pub(super) fn broken(links: &[Link], turns: &[&Firing]) -> Vec<Broken> {
    let order = |at: &usize| (&links[*at].installed, &links[*at].rule);
    let places: BTreeMap<&Entity, usize> = links
        .iter()
        .enumerate()
        .map(|(at, link)| (&link.rule, at))
        .gather();
    let turns: Vec<Turn<'_>> = turns
        .iter()
        .filter_map(|turn| Some((*places.get(&turn.rule)?, *turn)))
        .collect();
    let mut goes: Vec<(usize, Vec<usize>)> = turned(links, &turns)
        .into_iter()
        .map(|ring| {
            let rules: BTreeSet<usize> = ring.iter().map(|(at, _)| *at).gather();
            let mut rules: Vec<usize> = rules.into_iter().collect();
            rules.arrange_by_key(order);
            (ends(links, &ring, &rules), rules)
        })
        .collect();
    if goes.is_empty() {
        let fired: Vec<Vec<usize>> = links
            .iter()
            .map(|link| {
                let others = links.iter().enumerate();
                let fired = others.filter(|(_, other)| link.fires(other));
                fired.map(|(at, _)| at).collect()
            })
            .collect();
        let found = cycles(&fired).into_iter();
        goes = found
            .filter_map(|ring| Some((ring.iter().copied().max_by_key(order)?, ring)))
            .collect();
    }
    // One rule may be the one to go of several.
    let mut broken: BTreeMap<&Entity, (usize, BTreeSet<&Entity>)> = BTreeMap::new();
    for (last, ring) in goes {
        let others = ring.iter().filter(|at| **at != last);
        let (_, beside) = broken
            .entry(&links[last].rule)
            .or_insert_with(|| (last, BTreeSet::new()));
        beside.extend(others.map(|at| &links[*at].rule));
    }
    let broken = broken.into_iter().map(|(rule, (last, beside))| Broken {
        rule: rule.clone(),
        installed: links[last].installed.clone(),
        beside: beside.into_iter().cloned().collect(),
    });
    broken.collect()
}

/// A match, with the place of its rule among the links.
type Turn<'t> = (usize, &'t Firing);

/// Which of `rules`, those of the matches `ring` in the order they were
/// installed, is to go: the last one without which the others come to rest.
/// Where no single one is enough, the first that those before it turn with;
/// and where the matches do not say how they go on, as where a number grows
/// with each, the last.
fn ends(links: &[Link], ring: &[Turn<'_>], rules: &[usize]) -> usize {
    let last = rules[rules.len() - 1];
    let of = |turns: &dyn Fn(usize) -> bool| {
        let left = ring.iter().filter(|(at, _)| turns(*at));
        goes_on(links, left.copied().collect())
    };
    if !of(&|_| true) {
        return last;
    }
    let mut enough = rules.iter().rev();
    if let Some(rule) = enough.find(|rule| !of(&|at| at != **rule)) {
        return *rule;
    }
    let first = (1..=rules.len()).find(|first| of(&|at| rules[..*first].contains(&at)));
    first.map_or(last, |first| rules[first - 1])
}

/// What matches do to one cell: how many add each value and take it out, and
/// how many leave their own there alone.
#[derive(Default)]
struct Tally<'t> {
    adds: HashMap<&'t Value, usize>,
    takes: HashMap<&'t Value, usize>,
    replaces: usize,
    replaces_by: HashMap<&'t Value, usize>,
}

impl Tally<'_> {
    /// Whether a match adds `is`, or anything where it is not said.
    fn adds(&self, is: Option<&Value>) -> bool {
        match is {
            Some(is) => self.adds.contains_key(is),
            None => !self.adds.is_empty(),
        }
    }

    /// Whether a match takes `is` out, or anything where it is not said.
    fn takes(&self, is: Option<&Value>) -> bool {
        match is {
            Some(is) => {
                let own = self.replaces_by.get(is).copied().unwrap_or_default();
                self.takes.contains_key(is) || self.replaces > own
            }
            None => !self.takes.is_empty(),
        }
    }
}

/// Whether some of `turns` keep one another going, once each has fired: all
/// that one of them takes from another is given again by one of them, and each
/// is given something anew.
fn goes_on(links: &[Link], mut turns: Vec<Turn<'_>>) -> bool {
    // What deductive rules conclude from a change is not followed: a match that
    // rests on it may go on.
    let rules: BTreeSet<usize> = turns.iter().map(|(at, _)| *at).gather();
    let derived: BTreeSet<&Reach> = rules
        .iter()
        .flat_map(|at| &links[*at].moves.derived)
        .gather();
    loop {
        let mut cells: HashMap<(&Reach, &Entity), Tally<'_>> = HashMap::new();
        for moved in turns.iter().flat_map(|(_, turn)| &turn.writes) {
            let tally = cells.entry((&moved.the, &moved.of)).or_default();
            if moved.does == Does::Retracts {
                *tally.takes.entry(&moved.is).or_default() += 1;
                continue;
            }
            *tally.adds.entry(&moved.is).or_default() += 1;
            if moved.does == Does::Replaces {
                tally.replaces += 1;
                *tally.replaces_by.entry(&moved.is).or_default() += 1;
            }
        }
        let held = turns.len();
        let lasts = |(at, turn): &Turn<'_>| {
            let mut anew = false;
            for read in &turn.reads {
                let known = matches!(read.the, Reach::Relation(_))
                    && (read.is.is_some() || read.unless)
                    && !derived.iter().any(|reach| read.the.overlaps(reach));
                let (given, taken) = match &read.of {
                    Some(of) if known => {
                        let is = read.is.as_ref();
                        let tally = cells.get(&(&read.the, of));
                        let adds = tally.is_some_and(|tally| tally.adds(is));
                        let takes = tally.is_some_and(|tally| tally.takes(is));
                        match read.unless {
                            true => (takes, adds),
                            false => (adds, takes),
                        }
                    }
                    _ => (true, false),
                };
                if taken && !given {
                    return false;
                }
                anew |= given && links[*at].woken_by(&read.the);
            }
            anew
        };
        let left: Vec<Turn<'_>> = turns.iter().copied().filter(lasts).collect();
        turns = left;
        if turns.is_empty() || turns.len() == held {
            return !turns.is_empty();
        }
    }
}

/// The matches of each cycle that `turns` make and no other feeds.
///
/// A match leads to another over a relation it changed and the other rests on:
/// of one entity, or of any where one side does not say which. What deductive
/// rules conclude from a change is of any.
fn turned<'t>(links: &[Link], turns: &[Turn<'t>]) -> Vec<Vec<Turn<'t>>> {
    // The cells read, each a node after the matches, and the matches it leads
    // to: a change leads over a cell, so as many matches as read one and
    // change it take no edge for each pair.
    let mut edges: Vec<Vec<usize>> = vec![Vec::new(); turns.len()];
    let mut read: BTreeMap<&Reach, BTreeMap<Option<&Entity>, usize>> = BTreeMap::new();
    for (node, (at, turn)) in turns.iter().enumerate() {
        let woken = turn.reads.iter();
        for Rests { the, of, .. } in woken.filter(|read| links[*at].woken_by(&read.the)) {
            let cells = read.entry(the).or_default();
            let cell = *cells.entry(of.as_ref()).or_insert_with(|| {
                edges.push(Vec::new());
                edges.len() - 1
            });
            edges[cell].push(node);
        }
    }
    // Every cell read of a relation, for a change that does not say of what.
    let mut whole: BTreeMap<&Reach, usize> = BTreeMap::new();
    for (reach, cells) in &read {
        whole.insert(reach, edges.len());
        edges.push(cells.values().copied().collect());
    }
    for (node, (at, turn)) in turns.iter().enumerate() {
        for Moved { the, of, .. } in &turn.writes {
            for (_, cells) in read.iter().filter(|(read, _)| read.overlaps(the)) {
                let same = cells.get(&Some(of));
                let any = cells.get(&None);
                edges[node].extend(same.into_iter().chain(any));
            }
        }
        for reach in &links[*at].moves.derived {
            let read = whole.iter().filter(|(read, _)| read.overlaps(reach));
            edges[node].extend(read.map(|(_, cells)| *cells));
        }
    }
    let matches = |ring: Vec<usize>| {
        let turns = ring.into_iter().filter_map(|node| turns.get(node));
        turns.copied().collect()
    };
    cycles(&edges).into_iter().map(matches).collect()
}

/// The nodes that lead back to themselves over `edges`, those that lead to
/// each other together, but for those another such cycle leads to.
fn cycles(edges: &[Vec<usize>]) -> Vec<Vec<usize>> {
    let mut reversed: Vec<Vec<usize>> = vec![Vec::new(); edges.len()];
    for (from, targets) in edges.iter().enumerate() {
        for to in targets {
            reversed[*to].push(from);
        }
    }
    // Each node once all it leads to are listed.
    let mut listed = Vec::with_capacity(edges.len());
    let mut seen = vec![false; edges.len()];
    for start in 0..edges.len() {
        if seen[start] {
            continue;
        }
        seen[start] = true;
        let mut open = vec![(start, 0)];
        while let Some((node, next)) = open.last_mut() {
            match edges[*node].get(*next) {
                Some(&to) => {
                    *next += 1;
                    if !seen[to] {
                        seen[to] = true;
                        open.push((to, 0));
                    }
                }
                None => {
                    listed.push(*node);
                    open.pop();
                }
            }
        }
    }
    let mut taken = vec![false; edges.len()];
    // The nodes of a cycle and those one leads to: what leads to a node is
    // looked at before it.
    let mut below = vec![false; edges.len()];
    let mut cycles = Vec::new();
    for start in listed.into_iter().rev() {
        if taken[start] {
            continue;
        }
        taken[start] = true;
        let mut cycle = vec![start];
        let mut at = 0;
        while let Some(&node) = cycle.get(at) {
            at += 1;
            for &from in &reversed[node] {
                if !taken[from] {
                    taken[from] = true;
                    cycle.push(from);
                }
            }
        }
        let mut from = cycle.iter().flat_map(|node| &reversed[*node]);
        let fed = from.any(|from| below[*from]);
        let turns = cycle.len() > 1 || edges[start].contains(&start);
        for node in &cycle {
            below[*node] = fed || turns;
        }
        if turns && !fed {
            cycles.push(cycle);
        }
    }
    cycles
}

/// Why `rule` is set aside, its cycle being it and `beside`. It names them
/// all: the report ends once any of them is withdrawn.
pub(super) fn reason(rule: &Entity, beside: &[Entity], rounds: u32) -> String {
    let settles = format!("rule {rule}'s firings {UNSETTLED} {rounds} rounds of induction");
    if beside.is_empty() {
        return format!("{settles}, and were set aside");
    }
    let named: Vec<&str> = beside.iter().map(Entity::as_str).collect();
    format!(
        "{settles} beside those of {}, and were set aside: of the rules without \
         which the others end it is the one installed last",
        named.join(", ")
    )
}

/// The refusal of a commit that did not settle within `rounds`, for the rule
/// of `broken`, which it installs, where one is known.
pub(super) fn divergence(rounds: u32, broken: Option<Broken>) -> CommitError {
    let (rule, beside) = match broken {
        Some(Broken { rule, beside, .. }) => (Some(rule), beside),
        None => (None, Vec::new()),
    };
    CommitError::InductionDivergence(Box::new(Divergence {
        rounds,
        rule,
        beside,
    }))
}

/// The rules a commit, or what arrived before it, withdraws: a cycle one was
/// of is no more, so no rule is set aside for it any longer.
#[derive(Debug, Default)]
pub(crate) struct Withdrawn(BTreeSet<Entity>);

impl Withdrawn {
    /// Note the rules whose bodies `rows` retract. A merge that dates a body
    /// anew says it left and came, and one may move to another layer: neither
    /// withdraws the rule.
    pub(super) fn note<'a>(&mut self, rows: impl Iterator<Item = &'a Instruction>) {
        let bodies = rows.filter(|row| row.fact().the == *SOURCE);
        let (came, left): (Vec<_>, Vec<_>) = bodies.partition(|row| row.asserted().is_some());
        let left = left.into_iter().map(|row| &row.fact().of);
        let left = left.filter(|rule| !came.iter().any(|row| row.fact().of == **rule));
        self.0.extend(left.cloned());
    }

    /// Whether the report `reason` of `rule` is of a cycle that is no more.
    pub(crate) fn ends(&self, rule: &Entity, reason: &str) -> bool {
        reason.contains(UNSETTLED)
            && (self.0.contains(rule) || self.0.iter().any(|gone| reason.contains(gone.as_str())))
    }

    /// Whether none left.
    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rings(edges: &[&[usize]]) -> Vec<Vec<usize>> {
        let edges: Vec<Vec<usize>> = edges.iter().map(|to| to.to_vec()).collect();
        let mut found = cycles(&edges);
        for ring in &mut found {
            ring.sort_unstable();
        }
        found.sort();
        found
    }

    /// The nodes of a cycle are found together, one that feeds itself
    /// alone, and one that only leads into a cycle or out of it not at all. Nor
    /// is a cycle that another leads to, through a node of neither too.
    #[dialog_common::test]
    fn it_finds_each_cycle_and_nothing_beside_it() {
        assert_eq!(rings(&[&[1], &[0, 2], &[]]), vec![vec![0, 1]]);
        assert_eq!(rings(&[&[1], &[2], &[1], &[3]]), vec![vec![1, 2], vec![3]]);
        assert_eq!(rings(&[&[1], &[2], &[1, 3], &[3]]), vec![vec![1, 2]]);
        assert_eq!(rings(&[&[0], &[2], &[1, 3], &[0]]), vec![vec![1, 2]]);
        assert_eq!(rings(&[&[1], &[2], &[]]), Vec::<Vec<usize>>::new());
        assert_eq!(rings(&[&[1], &[2], &[0]]), vec![vec![0, 1, 2]]);
    }
}
