//! The cycles of a program taken one rule at a time, in the order the
//! rules were installed: which rules would give a relation on a cycle a
//! second type.
//!
//! [`TypedLoops`] holds the rules kept so far, with the cycles they make,
//! and answers for the next one whether it may be kept beside them. So a
//! program is judged as if each rule had been committed after those before
//! it, and a rule kept is never given up for a later one.
//!
//! A rule changes the cycles only where a relation it reads leads back to
//! what it concludes. That is looked for from both ends at once, and given
//! up once either end is exhausted, so a rule that nothing reads yet, or
//! that reads what leads nowhere, costs a few steps however large the
//! cycles beside it are.

use dialog_common::{Arrange as _, Gather as _};
use std::collections::{BTreeMap, BTreeSet};
use std::iter::once;

use crate::types::Type;

/// What one rule adds to a program, each node by its place in the graph.
#[derive(Clone, Debug, Default)]
pub(super) struct Added {
    /// What it concludes.
    pub(super) concludes: usize,
    /// The type it concludes it under, if any.
    pub(super) under: Option<Type>,
    /// What its body reads.
    pub(super) reads: Vec<usize>,
    /// Those of `reads` it reads under a type.
    pub(super) typed: Vec<(usize, Type)>,
}

/// A relation on a cycle that a rule would give a second type.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Twice {
    /// The least such relation.
    pub(super) relation: usize,
    /// The two least types it would have.
    pub(super) types: [Type; 2],
    /// The nodes of the cycle, in order.
    pub(super) cycle: Vec<usize>,
}

/// The rules kept so far and the cycles they make.
pub(super) struct TypedLoops {
    /// What each node reads, and what reads it.
    reads: Vec<Vec<usize>>,
    read_by: Vec<Vec<usize>>,
    /// Each type a rule concludes the node under.
    under: Vec<Vec<Type>>,
    /// Each type a rule concluding the node reads another under.
    typed: Vec<Vec<(usize, Type)>>,
    /// The cycle each node is on, those of one cycle alike.
    cycle: Vec<Option<usize>>,
    /// The types each node has on its cycle: one at most, but where what
    /// is always there gives it more.
    given: Vec<BTreeSet<Type>>,
    /// How many cycles were named.
    cycles: usize,
}

impl TypedLoops {
    /// No rules, over `nodes` nodes.
    pub(super) fn over(nodes: usize) -> Self {
        Self {
            reads: vec![Vec::new(); nodes],
            read_by: vec![Vec::new(); nodes],
            under: vec![Vec::new(); nodes],
            typed: vec![Vec::new(); nodes],
            cycle: vec![None; nodes],
            given: vec![BTreeSet::new(); nodes],
            cycles: 0,
        }
    }

    /// Hold `rule`, which is always there: whatever types it gives.
    pub(super) fn hold(&mut self, rule: Added) {
        let (cycle, gained) = self.with(&rule);
        self.take(rule, cycle, gained);
    }

    /// Keep `rule`, unless it would give a relation on a cycle a second
    /// type: then it is left out, and the relation is answered.
    pub(super) fn keep(&mut self, rule: Added) -> Option<Twice> {
        let (cycle, gained) = self.with(&rule);
        let twice = gained.iter().find_map(|(relation, gained)| {
            let known = &self.given[*relation];
            let mut types = known.union(gained);
            let types = [*types.next()?, *types.next()?];
            // One that has two of what is always there gains none by a rule
            // of either.
            (!gained.is_subset(known)).then_some((*relation, types))
        });
        let Some((relation, types)) = twice else {
            self.take(rule, cycle, gained);
            return None;
        };
        let mut cycle = match cycle.is_empty() {
            false => cycle,
            true => {
                let on = self.cycle[relation];
                let nodes = 0..self.cycle.len();
                nodes.filter(|node| self.cycle[*node] == on).collect()
            }
        };
        cycle.arrange();
        Some(Twice {
            relation,
            types,
            cycle,
        })
    }

    /// The nodes that `rule` would put on one cycle, none where it makes
    /// none and joins none, and the types it would give by relation.
    fn with(&self, rule: &Added) -> (Vec<usize>, BTreeMap<usize, BTreeSet<Type>>) {
        let mut gained: BTreeMap<usize, BTreeSet<Type>> = BTreeMap::new();
        let mut give = |relation: usize, kind: Type| {
            gained.entry(relation).or_default().insert(kind);
        };
        let joined = self.joined(rule);
        let on: BTreeSet<usize> = joined.iter().copied().gather();
        // With no cycle joined, those of the cycle it concludes into.
        let own = self.cycle[rule.concludes];
        let beside = |node: usize| match on.is_empty() {
            true => own.is_some() && self.cycle[node] == own,
            false => on.contains(&node),
        };
        for &node in &joined {
            for kind in &self.under[node] {
                give(node, *kind);
            }
            for (read, kind) in &self.typed[node] {
                if on.contains(read) {
                    give(*read, *kind);
                }
            }
        }
        if beside(rule.concludes) {
            if let Some(kind) = rule.under {
                give(rule.concludes, kind);
            }
            for (read, kind) in &rule.typed {
                if beside(*read) {
                    give(*read, *kind);
                }
            }
        }
        (joined, gained)
    }

    /// The nodes that would be on one cycle once what `rule` concludes
    /// reads what it does: those reached from what it reads that lead to
    /// what it concludes. None where that joins no node to a cycle.
    fn joined(&self, rule: &Added) -> Vec<usize> {
        let head = rule.concludes;
        let own = self.cycle[head];
        let known = |read: usize| own.is_some() && self.cycle[read] == own;
        let starts: BTreeSet<usize> = rule
            .reads
            .iter()
            .copied()
            .filter(|read| !known(*read))
            .gather();
        if starts.is_empty() {
            return Vec::new();
        }
        let mut ahead = Walk::from(starts.iter().copied());
        let mut behind = Walk::from(once(head));
        loop {
            if !ahead.step(&self.reads, |_| true) {
                // Everything reached from what it reads: those of it that
                // lead back.
                if !ahead.seen.contains(&head) {
                    return Vec::new();
                }
                let mut back = Walk::from(once(head));
                while back.step(&self.read_by, |node| ahead.seen.contains(&node)) {}
                return back.seen.into_iter().collect();
            }
            if !behind.step(&self.read_by, |_| true) {
                // Everything that leads to what it concludes: those of it
                // that what it reads reaches.
                let starts = starts.iter().copied();
                let mut on = Walk::from(starts.filter(|read| behind.seen.contains(read)));
                while on.step(&self.reads, |node| behind.seen.contains(&node)) {}
                return on.seen.into_iter().collect();
            }
        }
    }

    /// Hold `rule`, which puts the nodes `joined` on one cycle and gives
    /// the types `gained`.
    fn take(&mut self, rule: Added, joined: Vec<usize>, gained: BTreeMap<usize, BTreeSet<Type>>) {
        if !joined.is_empty() {
            for node in joined {
                self.cycle[node] = Some(self.cycles);
            }
            self.cycles += 1;
        }
        for (relation, kinds) in gained {
            self.given[relation].extend(kinds);
        }
        let head = rule.concludes;
        for read in &rule.reads {
            self.read_by[*read].push(head);
        }
        self.reads[head].extend(rule.reads);
        self.under[head].extend(rule.under);
        self.typed[head].extend(rule.typed);
    }
}

/// A walk of the nodes some lead to, one node a step.
struct Walk {
    seen: BTreeSet<usize>,
    next: Vec<usize>,
}

impl Walk {
    fn from(starts: impl Iterator<Item = usize>) -> Self {
        let seen: BTreeSet<usize> = starts.gather();
        let next = seen.iter().copied().collect();
        Self { seen, next }
    }

    /// Go on from one node to those of `edges` that `within` admits.
    /// `false` once there is none to go on from.
    fn step(&mut self, edges: &[Vec<usize>], within: impl Fn(usize) -> bool) -> bool {
        let Some(node) = self.next.pop() else {
            return false;
        };
        for &to in &edges[node] {
            if within(to) && self.seen.insert(to) {
                self.next.push(to);
            }
        }
        true
    }
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::super::components;
    use super::*;

    /// The nodes of the cycle each relation `rules` type twice is on, by
    /// the relation, from the rules alone.
    fn twice(nodes: usize, rules: &[Added]) -> BTreeMap<usize, (BTreeSet<Type>, Vec<usize>)> {
        let mut reads = vec![Vec::new(); nodes];
        for rule in rules {
            reads[rule.concludes].extend(rule.reads.iter().copied());
        }
        let component = components(&reads);
        let members = |of: usize| -> Vec<usize> {
            let same = |node: &usize| component[*node] == component[of];
            (0..nodes).filter(same).collect()
        };
        let cyclic = |node: usize| members(node).len() > 1 || reads[node].contains(&node);
        let mut given: BTreeMap<usize, BTreeSet<Type>> = BTreeMap::new();
        for rule in rules.iter().filter(|rule| cyclic(rule.concludes)) {
            let head = rule.concludes;
            if let Some(kind) = rule.under {
                given.entry(head).or_default().insert(kind);
            }
            for (read, kind) in &rule.typed {
                if component[*read] == component[head] {
                    given.entry(*read).or_default().insert(*kind);
                }
            }
        }
        given
            .into_iter()
            .filter(|(_, types)| types.len() > 1)
            .map(|(node, types)| (node, (types, members(node))))
            .collect()
    }

    /// Of many programs of few relations, each rule is left out exactly
    /// where the rules kept before it and it type a relation on a cycle
    /// twice, and the least such relation, its two least types and its
    /// cycle are answered.
    #[dialog_common::test]
    fn it_leaves_out_each_rule_that_types_a_cycle_twice_beside_those_kept() {
        let mut state = 0x9e37_79b9_7f4a_7c15_u64;
        let mut below = |end: usize| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state % end as u64) as usize
        };
        let types = [Type::SignedInt, Type::String, Type::Float];
        let (mut left_out, mut kept_after) = (0, 0);
        for _ in 0..3_000 {
            let nodes = 2 + below(6);
            let mut loops = TypedLoops::over(nodes);
            let mut kept: Vec<Added> = Vec::new();
            let mut any = false;
            for _ in 0..(2 + below(14)) {
                let mut rule = Added {
                    concludes: below(nodes),
                    ..Added::default()
                };
                rule.under = types.get(below(5)).copied();
                for _ in 0..below(3) {
                    let read = below(nodes);
                    rule.reads.push(read);
                    rule.typed
                        .extend(types.get(below(5)).map(|kind| (read, *kind)));
                }
                kept.push(rule.clone());
                let expected = twice(nodes, &kept);
                let expected = expected.iter().next().map(|(relation, (types, cycle))| {
                    let mut types = types.iter().copied();
                    let two = (types.next(), types.next());
                    (*relation, two, cycle.clone())
                });
                let found = loops.keep(rule);
                let found = found.map(|twice| {
                    let [first, second] = twice.types;
                    (twice.relation, (Some(first), Some(second)), twice.cycle)
                });
                assert_eq!(found, expected, "{kept:?}");
                if found.is_some() {
                    kept.pop();
                    left_out += 1;
                    any = true;
                } else if any {
                    kept_after += 1;
                }
            }
        }
        assert!(left_out > 1_000 && kept_after > 1_000, "both are met");
    }
}
