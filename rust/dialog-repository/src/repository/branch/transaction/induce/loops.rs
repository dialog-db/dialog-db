//! Which rules keep the rounds of a run going.
//!
//! A run goes on while its rules write what wakes others. Each round follows
//! from the one before alone, so a run without an end has a loop in it: rules
//! that wake one another round and round. Those are what is to be set aside. A
//! rule that only reads what a loop writes ends once the loop does, and a chain
//! of rules ends by itself, however long it is.
//!
//! Which rule wakes which is told as the rounds tell it: by the triggers that
//! what a rule wrote is filed under, through the deductive rules over it. So a
//! rule that woke another in a round is never missed.

use std::collections::{BTreeMap, BTreeSet};
use std::mem::take;

use dialog_corpus::{Changes, Entity, Relation};
use dialog_query::rule::statement::Reach;

use super::trigger::Stimulus;
use super::{Dispatch, OverlayTriggers, RuleEnv, Watch};
use crate::CommitError;
use crate::stack::effect::invoked;

/// What each rule wrote in the later rounds of a run.
#[derive(Default)]
pub(super) struct Late {
    /// The relations each wrote, in every round noted but the last.
    wrote: BTreeMap<Entity, BTreeSet<Relation>>,
    /// Those of the last round, which no round has looked up the readers of.
    last: BTreeMap<Entity, BTreeSet<Relation>>,
}

/// The rules of the loops that keep a run going.
#[derive(Debug, Default, PartialEq)]
pub(super) struct Loops {
    /// Those that wrote in the last round.
    pub(super) writing: BTreeSet<Entity>,
    /// Every one of them, whatever round it writes in.
    pub(super) all: BTreeSet<Entity>,
}

impl Late {
    /// Begins the notes of another round.
    pub(super) fn turn(&mut self) {
        for (rule, relations) in take(&mut self.last) {
            self.wrote.entry(rule).or_default().extend(relations);
        }
    }

    /// Notes what `rule` wrote in this round, with what the round after it
    /// says of the commands among them where that is `marked`.
    pub(super) fn note(
        &mut self,
        rule: &Entity,
        derived: &Changes,
        emitted: &Changes,
        marked: Option<u32>,
    ) {
        let mut stimulus = Stimulus::default();
        stimulus.land_layered(derived);
        stimulus.land(derived.clone().into_instructions());
        stimulus.dispatch(emitted);
        if let Some(round) = marked {
            stimulus.dispatch(&invoked(emitted, round));
        }
        let relations = stimulus.rows.iter().map(|row| row.fact().the.clone());
        let wrote = self.last.entry(rule.clone()).or_default();
        wrote.extend(relations);
    }

    /// The loops that keep the run going: those with a rule that wrote in the
    /// last round, and which no other such loop wakes. What another one wakes
    /// may end once that has.
    ///
    /// Reads nothing the rounds have not: what the last round wrote is left
    /// out, so a loop it closed for the first time is not found yet. It is once
    /// it has gone round again.
    pub(super) async fn loops<Env: RuleEnv>(
        &self,
        dispatch: &Dispatch<'_>,
        overlay: &OverlayTriggers,
        env: &Env,
    ) -> Result<Loops, CommitError> {
        let mut wakes: BTreeMap<&Entity, BTreeSet<Entity>> = BTreeMap::new();
        for (rule, relations) in &self.wrote {
            let mut touched: BTreeSet<Reach> =
                relations.iter().cloned().map(Reach::Relation).collect();
            let mut derived = BTreeSet::new();
            dispatch
                .expand_through_deduction(&mut touched, &mut derived, overlay, env)
                .await?;
            let keys = touched.iter().flat_map(Reach::probes);
            let woken = dispatch.rules(Watch::On, keys, overlay, env).await?;
            let woken = woken.into_keys().filter(|woken| self.noted(woken));
            wakes.insert(rule, woken.collect());
        }
        Ok(ongoing(&wakes, self.last.keys()))
    }

    fn noted(&self, rule: &Entity) -> bool {
        self.wrote.contains_key(rule) || self.last.contains_key(rule)
    }
}

/// Of the loops among `wakes`, the ones [`Late::loops`] tells of, `writing`
/// being the rules that wrote in the last round.
fn ongoing<'a>(
    wakes: &BTreeMap<&Entity, BTreeSet<Entity>>,
    writing: impl Iterator<Item = &'a Entity>,
) -> Loops {
    // What each of them wakes in the end, of those that wake themselves.
    let reached: Vec<(&Entity, BTreeSet<&Entity>)> = writing
        .map(|rule| (rule, reach(wakes, rule)))
        .filter(|(rule, reached)| reached.contains(rule))
        .collect();
    let mut loops = Loops::default();
    for (rule, reaches) in &reached {
        let woken = reached
            .iter()
            .any(|(other, others)| others.contains(rule) && !reaches.contains(other));
        if woken {
            continue;
        }
        loops.writing.insert((*rule).clone());
        if !loops.all.contains(rule) {
            let own = reaches.iter().filter(|on| reach(wakes, on).contains(rule));
            loops.all.extend(own.map(|on| (*on).clone()));
        }
    }
    loops
}

/// Every rule `rule` wakes, by itself or through others.
fn reach<'a>(
    wakes: &'a BTreeMap<&Entity, BTreeSet<Entity>>,
    rule: &Entity,
) -> BTreeSet<&'a Entity> {
    let mut reached = BTreeSet::new();
    let mut open: Vec<&Entity> = wakes.get(rule).into_iter().flatten().collect();
    while let Some(next) = open.pop() {
        if reached.insert(next) {
            open.extend(wakes.get(next).into_iter().flatten());
        }
    }
    reached
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::*;

    fn rules(names: &str) -> BTreeSet<Entity> {
        let names = names.chars();
        names
            .map(|name| format!("rule:{name}").parse().expect("an entity"))
            .collect()
    }

    /// The loops of `edges`, each a rule and those it wakes, with `writing` in
    /// the last round: those writing, and all.
    fn found(edges: &[(&str, &str)], writing: &str) -> (BTreeSet<Entity>, BTreeSet<Entity>) {
        let edges: Vec<_> = edges
            .iter()
            .map(|(rule, woken)| (rules(rule), rules(woken)))
            .collect();
        let wakes = edges
            .iter()
            .flat_map(|(rule, woken)| rule.iter().map(|rule| (rule, woken.clone())))
            .collect();
        let loops = ongoing(&wakes, rules(writing).iter());
        (loops.writing, loops.all)
    }

    #[dialog_common::test]
    fn it_finds_no_loop_in_a_chain() {
        let chain = [("a", "b"), ("b", "c"), ("c", "d")];
        assert_eq!(found(&chain, "d"), (rules(""), rules("")));
    }

    #[dialog_common::test]
    fn it_takes_a_loop_and_not_what_reads_it() {
        let edges = [("a", "bc"), ("b", "a"), ("c", "d")];
        assert_eq!(found(&edges, "acd"), (rules("a"), rules("ab")));
        assert_eq!(found(&[("a", "ab")], "ab"), (rules("a"), rules("a")));
    }

    #[dialog_common::test]
    fn it_takes_a_loop_before_one_it_wakes() {
        let edges = [("a", "ab"), ("b", "c"), ("c", "b")];
        assert_eq!(found(&edges, "abc"), (rules("a"), rules("a")));
        // The first has ended, so the other goes on by itself.
        assert_eq!(found(&edges, "b"), (rules("b"), rules("bc")));
    }

    #[dialog_common::test]
    fn it_takes_every_loop_that_none_wakes() {
        let edges = [("a", "a"), ("b", "b"), ("c", "d"), ("d", "c")];
        assert_eq!(found(&edges, "abc"), (rules("abc"), rules("abcd")));
    }
}
