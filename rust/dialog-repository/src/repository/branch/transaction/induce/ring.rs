//! Which rule is set aside where firings do not settle.
//!
//! Two rules that undo one another fire for ever, and a commit ends that by
//! leaving one of them out. Replicas that hold the same rules have to leave
//! out the same one: each otherwise keeps what the other's rule undoes, and
//! every sync rewrites the value. So the choice looks at the rules and at when
//! each was installed ([`Installed`]), and not at what fired first, at which
//! value arrived or at how many rounds had run: of the rules of a cycle the
//! last one installed goes, and between rules of one revision the greater
//! identity. It is the order a cycle of deductive rules that types a relation
//! twice is broken in.
//!
//! A rule that only reads what a cycle writes is on no cycle, and stays. So,
//! at first, does each cycle that another one feeds: an effect that puts back
//! what its `unless` looks for reads what it writes, and looks like a cycle by
//! itself where a value it follows turns. The rounds run again without the
//! rule set aside, and a cycle that goes on by itself is found then.

use std::collections::{BTreeMap, BTreeSet};

use dialog_corpus::{Entity, Instruction};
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

/// The rules that derived something in a run, each with the round it last did
/// and the lines whose index names it.
#[derive(Default)]
pub(super) struct Firings {
    last: BTreeMap<Entity, (u32, Named)>,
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

    /// Forget what a run fired.
    pub(super) fn clear(&mut self) {
        self.last.clear();
    }

    /// How many rounds the run may take: [`MAX_ROUNDS`], and more where more
    /// than half as many rules derive. Rules on no cycle settle in as many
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

/// Of each cycle among `links` that no other feeds, the rule installed last.
pub(super) fn broken(links: Vec<Link>) -> Vec<Broken> {
    let fired: Vec<Vec<usize>> = links
        .iter()
        .map(|link| {
            let others = links.iter().enumerate();
            let fired = others.filter(|(_, other)| link.fires(other));
            fired.map(|(at, _)| at).collect()
        })
        .collect();
    let mut broken = Vec::new();
    for cycle in cycles(&fired) {
        let order = |at: &usize| (&links[*at].installed, &links[*at].rule);
        let Some(last) = cycle.iter().copied().max_by_key(order) else {
            continue;
        };
        let beside = cycle.iter().filter(|at| **at != last);
        let mut beside: Vec<Entity> = beside.map(|at| links[*at].rule.clone()).collect();
        beside.sort();
        broken.push(Broken {
            rule: links[last].rule.clone(),
            installed: links[last].installed.clone(),
            beside,
        });
    }
    broken.sort_by(|one, other| one.rule.cmp(&other.rule));
    broken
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
        "{settles} beside those of {}, and were set aside: of the rules that keep firing \
         one another it is the one installed last",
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
