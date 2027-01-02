//! The order a plan takes its premises in: the cheapest that can run, again
//! and again, and of several that cost the same the one after which the rest
//! costs least.
//!
//! Never the one listed first, nor one picked by what a variable is called.
//! The order premises are listed in is the order they were written in or, in
//! a rule read back from storage, that of their relations' names. Neither
//! that nor a variable's name says what a plan costs.

use std::cell::{Cell, OnceCell};
use std::cmp::{Ordering, Reverse};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::mem::replace;

use super::feasibility::Needs;
use super::{AWAITED_RANGE_COST, Exhausted, Looks, Planner, RelativeBound, range_keys};
use super::{Waits, awaits_relative_bound, compared, members, supplying};
use super::{keyed_cost, narrowed_cost, relative_cost};
use crate::attribute::The;
use crate::error::TypeError;
use crate::rule::canonical;
use crate::types::Any;
use crate::{Cardinality, Environment, Premise, Proposition, Term, Value};

/// How many premises a tie looks at, at most, in going on from each of
/// those tied: enough to plan a body of a dozen to its end from every one,
/// and a step from each of a body of a hundred.
const AHEAD: usize = 4096;

/// How many the ties of one plan look at together. A page plans while it
/// draws, so a body of hundreds that is one tie after another goes on
/// after the first of them, and takes the later ones by what they are.
const ALTOGETHER: usize = 4 * AHEAD;

/// How many premises the plan of a body looks at together to tell what waits
/// for a range ([`Waits`]). Each turn tells it anew, for each read a range
/// moves, so without an end a body of some hundred windows over lists would take
/// many seconds to plan. Past this each such read is taken after every other
/// that can run while it waits for a bound ([`Windows`]), which may wait for a
/// few more fetches one after another. Random bodies of up to
/// thirty windows are planned as without it, and one of three hundred takes a
/// second.
const WAITED: usize = 1 << 22;

fn waited() -> usize {
    #[cfg(test)]
    if let Some(set) = looks::set() {
        return set;
    }
    WAITED
}

/// How many premises may tie before they are told apart by structure, to
/// go on from one of each that are alike and not from every one.
const FEW: usize = 4;

/// How many other beginnings of a body are planned beside its own. A body
/// that ties more reads by a written value than this is still begun with the
/// smallest of those that sort first.
const RIVALS: usize = 7;

/// What a premise that can run costs is read from.
pub(super) struct Costs<'a> {
    pub planner: &'a Planner,
    pub premises: &'a [Premise],
    /// The layer each premise waits for, or empty where none does
    /// ([`awaited_layers`](super::awaited_layers)).
    pub awaited: Vec<Option<&'a str>>,
    pub proved: Option<&'a Environment>,
    pub relative: Option<&'a [RelativeBound]>,
}

/// What a premise costs. One that waits for its layer is taken after every
/// other that can run, whatever either costs.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct Price {
    waits: bool,
    cost: usize,
}

impl Costs<'_> {
    /// How many reads a range moves, at any point of the plan. Where there
    /// is one, it moves the cost of premises that hold none of its variables
    /// too ([`Waits`]).
    fn ranges(&self) -> usize {
        if self.relative.is_none() && self.proved.is_none() {
            return 0;
        }
        let nothing = Environment::new();
        let keys: HashSet<&str> = (self.relative.iter().flat_map(|relative| relative.iter()))
            .map(|range| range.key.as_str())
            .collect();
        let ranged = |premise: &&Premise| {
            range_keys(premise).any(|key| keys.contains(key))
                || self.proved.is_some_and(|proved| match premise {
                    Premise::Assert(Proposition::Attribute(query)) => {
                        query.takes_key_range(&nothing)
                    }
                    Premise::Assert(Proposition::Concept(query)) => {
                        query.takes_key_range(&nothing, proved)
                    }
                    _ => false,
                })
        };
        self.premises.iter().filter(ranged).count()
    }

    /// What the premise at `index`, which needs `needs`, costs where
    /// `bound` is bound, moved for what `waits` and by what is `relative` to
    /// it, and what it then binds.
    fn of(
        &self,
        index: usize,
        needs: &Needs,
        bound: &Environment,
        waits: Option<&Waits>,
        relative: Option<&[RelativeBound]>,
    ) -> Offer {
        let premise = &self.premises[index];
        // A value of a thousand variables is asked again as each is bound.
        if needs.holds_shapes() && needs.waits(bound) {
            return Offer::Waiting;
        }
        let Ok(binds) = needs.feasible(bound) else {
            return Offer::Waiting;
        };
        if matches!(premise, Premise::Unless(_)) {
            let cost = premise.estimate(bound).unwrap_or(usize::MAX);
            return Offer::Costs(Price { waits: false, cost }, binds);
        }
        let narrowed = narrowed_cost(premise, bound, self.proved)
            .or_else(|| self.proved.and_then(|_| keyed_cost(premise, bound)));
        // A read that a constant also narrows keeps that cost where it is
        // lower: the run-time range only adds to it.
        let cost = match (relative_cost(premise, bound, relative), narrowed) {
            (Some(relative), Some(narrowed)) => Some(relative.min(narrowed)),
            (relative, _) => relative,
        };
        let cost = cost
            .or_else(|| self.planner.ranged_cost(premise, bound))
            .or(narrowed)
            .or_else(|| premise.estimate(bound))
            .unwrap_or(usize::MAX);
        let cost = waits.map_or(cost, |waits| waits.cost(index, cost));
        let awaited = self.awaited.get(index).copied().flatten();
        let waits = awaited.is_some_and(|layer| !bound.contains(layer));
        Offer::Costs(Price { waits, cost }, binds)
    }
}

/// What bounds the reads a range moves, told once for a plan that looked at
/// [all it may](WAITED) to tell it at each turn.
struct Windows {
    /// The comparisons that bound the key of each premise.
    ranges: Vec<Vec<RelativeBound>>,
    /// Those of them whose other side can come to be bound without the read
    /// of the premise, which waits for them. The other side of the rest is
    /// found in the entries the premise itself reads.
    awaited: Vec<Vec<RelativeBound>>,
    /// The premises each variable bounds the key of.
    bounded: HashMap<String, Vec<usize>>,
}

/// A premise a plan takes: its place among the body's, what it costs there,
/// the variables bound before it and those it binds.
pub(super) struct Taken {
    pub index: usize,
    pub cost: usize,
    pub scope: Environment,
    pub binds: Environment,
}

/// The premises of a body in the order a plan takes them.
pub(super) struct Ordered {
    pub order: Vec<Taken>,
    /// What is bound after them.
    pub bound: Environment,
    /// The reads the plan could as well have begun with ([`Order::rivals`]).
    pub rivals: Vec<usize>,
}

/// What is known of a premise at one point of a plan.
#[derive(Clone)]
enum Offer {
    /// It was planned.
    Taken,
    /// It needs a variable nothing binds yet.
    Waiting,
    /// It can run, at this cost, and binds these variables.
    Costs(Price, Environment),
}

/// What a premise is offered at, and the turn of the plan that last bound a
/// variable it holds, from 1; 0 where none has.
#[derive(Clone)]
struct Offered {
    offer: Offer,
    since: usize,
}

/// A plan under way: what each premise costs now, and what is bound.
struct Way {
    offers: Vec<Offered>,
    bound: Environment,
    /// How many premises were taken.
    turn: usize,
    /// Whether what waits for a range is told anew at each turn ([`WAITED`]).
    ranging: bool,
    /// How many premises may still be looked at to tell what waits.
    looks: Looks,
    /// The premises that can run, sorted, in the plan of a long body
    /// ([`Ready`]). Without it each turn looks through them all.
    ready: Option<Ready>,
}

/// The premises that can run, the one a tie ends with first, so that a turn
/// takes it without looking at the others that cost the same. A body of
/// thousands may be one such tie at each step.
///
/// Only for a plan that is not `ranging`: what a turn binds then changes what a
/// premise sorts by only where it holds a variable of it, or binds the other
/// side of a comparison that holds one.
struct Ready {
    /// What each premise is sorted by, where it can run.
    keys: Vec<Option<Key>>,
    sorted: BTreeSet<(Key, usize)>,
    /// Of the premises that cost the same, how many there are and how many
    /// bind a variable another premise holds ([`Order::idle`]).
    tied: HashMap<Price, (usize, usize)>,
    /// How many premises cost the same and let as many comparisons run.
    enabling: HashMap<(Price, Reverse<usize>), usize>,
    /// Whether the keys tell premises of one kind apart.
    apart: bool,
    /// How many comparisons wait for each variable alone.
    awaited: HashMap<String, usize>,
}

/// What a premise that can run sorts by: what it costs, how many comparisons
/// it lets run ([`Order::enabled`]), and then as [`Order::compare`] has it.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Key {
    price: Price,
    enabled: Reverse<usize>,
    any_relation: bool,
    several: bool,
    written: Reverse<usize>,
    latest: Reverse<usize>,
    /// Its place among the body's by what it is called and its shape
    /// ([`Order::kinds`]).
    kind: usize,
    /// Its place among those of its kind, or 0 while none is asked for
    /// ([`Ready::apart`]).
    own: usize,
    /// Whether it binds a variable another premise holds. Never what decides:
    /// where it differs, so does `own` once two are alike in all before it.
    shares: bool,
}

impl Ready {
    fn new(premises: usize) -> Self {
        Ready {
            keys: vec![None; premises],
            sorted: BTreeSet::new(),
            tied: HashMap::new(),
            enabling: HashMap::new(),
            apart: false,
            awaited: HashMap::new(),
        }
    }

    /// Sort the premise at `index` by `key`, or leave it out.
    fn set(&mut self, index: usize, key: Option<Key>) {
        let before = replace(&mut self.keys[index], key);
        if before == key {
            return;
        }
        if let Some(key) = before {
            self.sorted.remove(&(key, index));
            if let Some((count, sharing)) = self.tied.get_mut(&key.price) {
                *count -= 1;
                *sharing -= usize::from(key.shares);
            }
            if let Some(count) = self.enabling.get_mut(&(key.price, key.enabled)) {
                *count -= 1;
            }
        }
        if let Some(key) = key {
            self.sorted.insert((key, index));
            let (count, sharing) = self.tied.entry(key.price).or_default();
            *count += 1;
            *sharing += usize::from(key.shares);
            *self.enabling.entry((key.price, key.enabled)).or_default() += 1;
        }
    }
}

impl Way {
    /// The least any premise costs, the first listed that costs it, and
    /// whether others do.
    fn least(&self) -> Option<(Price, usize, bool)> {
        let mut found: Option<(Price, usize, bool)> = None;
        for (at, offered) in self.offers.iter().enumerate() {
            let Offer::Costs(cost, _) = &offered.offer else {
                continue;
            };
            match &mut found {
                Some((least, _, tie)) if cost == least => *tie = true,
                Some((least, _, _)) if cost > least => {}
                _ => found = Some((*cost, at, false)),
            }
        }
        found
    }

    /// The premises that cost `least`.
    fn tied(&self, least: Price) -> impl Iterator<Item = usize> {
        let ties = move |offered: &Offered| matches!(&offered.offer, Offer::Costs(cost, _) if *cost == least);
        let offers = self.offers.iter().enumerate();
        offers
            .filter(move |(_, offered)| ties(offered))
            .map(|(at, _)| at)
    }
}

/// What the premises sorted tell of a turn.
enum Decided {
    /// It takes this premise, at this price.
    Index(usize, Price),
    /// Several tie, and the plan may go on from each to tell them apart.
    Afforded,
}

/// Where a premise sorts among those of its shape.
#[derive(Clone, Copy, Default)]
struct Place {
    /// The place of its structure ([`canonical::Body::structure`]) among all.
    structure: usize,
    /// Its own.
    own: usize,
}

/// What a premise sorts by among those that cost the same, first to last.
#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct Rank<'a> {
    any_relation: bool,
    several: bool,
    written: Reverse<usize>,
    /// When a variable the premise holds was last bound, where it may give
    /// [several](Order::several) rows for each, and 0 elsewhere.
    ///
    /// A read by what was bound before the last read finds the same for each
    /// row that one gave: taken now it only multiplies them, and it finds no
    /// less later. One by what was just bound finds something else for each,
    /// and nothing for some, which are then not read for again.
    latest: Reverse<usize>,
    /// Whether it reads what the plan
    /// [begins with](super::Planner::beginning_with).
    begins: Reverse<bool>,
    called: (Option<&'a str>, Option<&'a str>),
}

/// The ordering of a body's premises into a plan.
pub(super) struct Order<'a> {
    costs: Costs<'a>,
    /// What is bound before the first of them.
    scope: &'a Environment,
    needs: Vec<Needs>,
    /// The premises that hold each variable, in the order they are listed,
    /// of a body longer than [`SHORT`]. A shorter one is looked through.
    holders: Option<HashMap<String, Vec<usize>>>,
    /// The reads a range moves ([`Costs::ranges`]). Where there is one, what
    /// is bound may move the cost of any premise, one that holds nothing of
    /// it too.
    ranges: usize,
    /// Whether a premise compares two values: where none does, no premise
    /// lets one run ([`enabled`](Self::enabled)), and nothing is asked.
    compares: bool,
    /// Each premise's shape ([`canonical::shape`]) and, of premises of one
    /// shape, their places ([`Place`]), read where a tie asks, so a plan
    /// with none pays for none.
    shapes: OnceCell<Vec<OnceCell<Vec<u8>>>>,
    places: OnceCell<Vec<Place>>,
    /// The place of each premise among all by what it is called and then by
    /// its shape, one place for those alike in both ([`kinds`](Self::kinds)).
    kinds: OnceCell<Vec<usize>>,
    /// The variables each is compared with, and by how many comparisons.
    compared: OnceCell<HashMap<&'a str, HashMap<&'a str, usize>>>,
    /// What bounds the reads a range moves ([`windows`](Self::windows)).
    windows: OnceCell<Windows>,
    /// How many premises the ties may still look at ([`ALTOGETHER`]).
    left: Cell<usize>,
    /// Go on from every premise tied and to the end of the body, with
    /// nothing left out: what the shortcuts are held against.
    #[cfg(test)]
    exhaustive: bool,
}

impl<'a> Order<'a> {
    /// The ordering of `costs`' premises where `scope` is bound.
    pub fn new(mut costs: Costs<'a>, scope: &'a Environment) -> Self {
        let needs: Vec<Needs> = costs.premises.iter().map(Needs::of).collect();
        let holders = (needs.len() > short()).then(|| holders(&needs));
        let ranges = costs.ranges();
        if ranges == 0 {
            // Comparisons that bound the key of no read move no cost.
            costs.relative = None;
        }
        Order {
            needs,
            holders,
            ranges,
            compares: costs.premises.iter().any(|it| compared(it).is_some()),
            costs,
            scope,
            shapes: OnceCell::new(),
            places: OnceCell::new(),
            kinds: OnceCell::new(),
            compared: OnceCell::new(),
            windows: OnceCell::new(),
            left: Cell::new(ALTOGETHER),
            #[cfg(test)]
            exhaustive: exhaustive::on(),
        }
    }

    /// Every premise, in the order the plan takes them, and what is bound
    /// after them; the error a body fails with where some can never run.
    pub fn plan(&self) -> Result<Ordered, TypeError> {
        self.plan_from(None)
    }

    /// [`plan`](Self::plan), its first read the one at `start` where there is
    /// one, which has to be among the [`rivals`](Ordered::rivals) of the
    /// plan without.
    pub fn plan_from(&self, start: Option<usize>) -> Result<Ordered, TypeError> {
        // A plan goes on from its ties as far as any other of the body does.
        self.left.set(ALTOGETHER);
        let mut way = Way {
            offers: vec![
                Offered {
                    offer: Offer::Waiting,
                    since: 0
                };
                self.needs.len()
            ],
            bound: self.scope.clone(),
            turn: 0,
            ranging: self.ranges > 0,
            looks: Looks(waited()),
            ready: None,
        };
        if !way.ranging {
            way.ready = self.ready(&way.bound);
        }
        self.ask(&mut way, 0..self.needs.len(), &[]);
        let mut order = Vec::with_capacity(self.needs.len());
        let mut rivals = None;
        while let Some((mut index, price)) = self.next(&mut way) {
            if rivals.is_none() && self.reads(index) {
                rivals = Some(self.rivals(&way, index, price));
                index = start.unwrap_or(index);
            }
            let scope = way.bound.clone();
            let binds = self.take(&mut way, index);
            order.push(Taken {
                index,
                cost: price.cost,
                scope,
                binds,
            });
        }
        if order.len() == self.needs.len() {
            return Ok(Ordered {
                order,
                bound: way.bound,
                rivals: rivals.unwrap_or_default(),
            });
        }
        let remaining: Vec<Premise> = self
            .costs
            .premises
            .iter()
            .zip(&way.offers)
            .filter(|(_, offered)| !matches!(offered.offer, Offer::Taken))
            .map(|(premise, _)| premise.clone())
            .collect();
        Err(Planner::unplannable(&remaining, &way.bound))
    }

    /// The premise to take next and what it costs: the one that costs least
    /// and, of several, the first of
    ///
    /// 1. one that is no read of a collection's entries whose key has a
    ///    bound that is still to be bound: that one reads every entry now,
    ///    and a range of them, or one, later;
    /// 2. the one whose bindings let more of the remaining filters run,
    ///    which then cut the rows the others are read for;
    /// 3. the one after which the rest of the body costs least, as far as
    ///    [`AHEAD`] lets it be followed;
    /// 4. the one that gives fewer rows for each, then the one that reads by
    ///    a longer value, then the one that reads by what was bound latest,
    ///    then the one that sorts first by what it is, its variables told
    ///    apart by where they occur and not by name
    ///    ([`compare`](Self::compare)).
    fn next(&self, way: &mut Way) -> Option<(usize, Price)> {
        let afforded = match self.decided(way) {
            Some(Decided::Index(index, price)) => return Some((index, price)),
            Some(Decided::Afforded) => true,
            None => false,
        };
        let way = &*way;
        let (cost, only, tie) = way.least()?;
        if !tie {
            return Some((only, cost));
        }
        if self.idle(way, way.tied(cost)) {
            return Some((self.first(way, way.tied(cost))?, cost));
        }
        let mut tied: Vec<usize> = way.tied(cost).collect();
        if let Some(relative) = self.costs.relative.filter(|_| way.ranging) {
            let premises = self.costs.premises;
            keep_least(&mut tied, |at| {
                awaits_relative_bound(&premises[at], &way.bound, relative)
            });
        }
        if self.compares {
            keep_least(&mut tied, |at| {
                Reverse(match &way.offers[at].offer {
                    Offer::Costs(_, binds) => self.enabled(&way.bound, at, binds),
                    Offer::Taken | Offer::Waiting => 0,
                })
            });
        }
        if self.exhaustive() {
            keep_least(&mut tied, |at| self.rest(way, at, usize::MAX));
        } else if afforded || self.afford(tied.len()) {
            self.represent(way, &mut tied);
            if tied.len() > FEW {
                tied.sort_by(|one, other| self.compare(way, *one, *other));
                // Of premises alike, one tells what the rest costs
                // after any.
                tied.dedup_by(|one, other| self.alike(*one, *other));
            }
            let steps = AHEAD / (tied.len() * self.needs.len() * (1 + self.ranges));
            let steps = steps.clamp(1, self.needs.len());
            if tied.len() > 1 && self.afford(tied.len() * steps) {
                keep_least(&mut tied, |at| self.rest(way, at, steps));
            }
        }
        Some((self.first(way, tied.into_iter())?, cost))
    }

    /// What [`next`](Self::next) takes, read off the premises sorted
    /// ([`Ready`]) where none that tie are gone on from, or that the tie may
    /// be. `None` where the premises are not sorted or none can run.
    fn decided(&self, way: &mut Way) -> Option<Decided> {
        let Way {
            offers,
            bound,
            ready,
            ..
        } = way;
        let ready = ready.as_mut()?;
        let (key, _) = *ready.sorted.first()?;
        let (tied, sharing) = ready.tied.get(&key.price).copied().unwrap_or_default();
        let enabling = ready.enabling.get(&(key.price, key.enabled)).copied();
        if tied > 1 && sharing > 0 && self.afford(enabling.unwrap_or_default()) {
            return Some(Decided::Afforded);
        }
        let mut alike = ready.sorted.iter().take(2).map(|(key, _)| Key {
            shares: false,
            ..*key
        });
        if !ready.apart && alike.next() == alike.next() {
            ready.apart = true;
            for index in 0..offers.len() {
                let key = self.key(offers, bound, index, ready);
                ready.set(index, key);
            }
        }
        let (key, index) = *ready.sorted.first()?;
        Some(Decided::Index(index, key.price))
    }

    /// The premises that can run to keep sorted where `bound` is bound, none
    /// yet, in a plan that does.
    fn ready(&self, bound: &Environment) -> Option<Ready> {
        if self.holders.is_none() || self.exhaustive() {
            return None;
        }
        let mut ready = Ready::new(self.needs.len());
        if self.compares {
            for sides in self.costs.premises.iter().filter_map(compared) {
                if let Some(side) = one_open(sides, bound) {
                    *ready.awaited.entry(side.to_string()).or_default() += 1;
                }
            }
        }
        Some(ready)
    }

    /// How many comparisons can run once `binds` is bound and cannot before:
    /// what [`enabled`](Self::enabled) gives, of those that each variable is
    /// `awaited` by alone, without looking at each of them.
    fn enabling(&self, binds: &Environment, awaited: &HashMap<String, usize>) -> usize {
        let sides = self.compared.get_or_init(|| {
            let mut by_side: HashMap<&str, HashMap<&str, usize>> = HashMap::new();
            for sides in self.costs.premises.iter().filter_map(compared) {
                if let [Some(one), Some(other)] = sides
                    && one != other
                {
                    for (one, other) in [(one, other), (other, one)] {
                        *by_side.entry(one).or_default().entry(other).or_default() += 1;
                    }
                }
            }
            by_side
        });
        let mut alone = 0;
        // Each comparison of two variables that are both bound, from each of
        // its sides.
        let mut both = 0;
        let few = binds.len();
        for name in binds.iter() {
            alone += awaited.get(name).copied().unwrap_or_default();
            let Some(others) = sides.get(name).filter(|_| few > 1) else {
                continue;
            };
            both += match others.len() < few {
                true => {
                    let held = others.iter().filter(|(other, _)| binds.contains(other));
                    held.map(|(_, count)| count).sum::<usize>()
                }
                false => binds.iter().filter_map(|other| others.get(other)).sum(),
            };
        }
        alone + both / 2
    }

    /// What the premise at `index` sorts by, if it can run. Its place among
    /// those of its kind is asked for where those `ready` are told apart.
    fn key(
        &self,
        offers: &[Offered],
        bound: &Environment,
        index: usize,
        ready: &Ready,
    ) -> Option<Key> {
        #[cfg(test)]
        asked::rank();
        let Offered {
            offer: Offer::Costs(price, binds),
            since,
        } = &offers[index]
        else {
            return None;
        };
        let several = self.several(bound, index);
        let enabled = match self.compares {
            true => self.enabling(binds, &ready.awaited),
            false => 0,
        };
        Some(Key {
            price: *price,
            enabled: Reverse(enabled),
            any_relation: self.any_relation(index),
            several,
            written: Reverse(self.written(index)),
            latest: Reverse(if several { *since } else { 0 }),
            kind: self.kinds()[index],
            own: if ready.apart {
                self.places()[index].own
            } else {
                0
            },
            shares: binds.iter().any(|name| self.is_shared(name)),
        })
    }

    /// The place of each premise among all by what the plan
    /// [begins with](Rank::begins), what it is called and its shape, one
    /// place for all alike in these.
    fn kinds(&self) -> &[usize] {
        self.kinds.get_or_init(|| {
            let called: Vec<_> = (0..self.needs.len())
                .map(|index| {
                    let called = self.called(index);
                    (Reverse(self.begins(called)), called)
                })
                .collect();
            let compare = |one: usize, other: usize| {
                let order = called[one].cmp(&called[other]);
                order.then_with(|| self.shape(one).cmp(self.shape(other)))
            };
            let mut sorted: Vec<usize> = (0..self.needs.len()).collect();
            sorted.sort_by(|one, other| compare(*one, *other));
            let mut kinds = vec![0; sorted.len()];
            let mut kind = 0;
            for (at, index) in sorted.iter().enumerate() {
                if at > 0 && compare(sorted[at - 1], *index) != Ordering::Equal {
                    kind += 1;
                }
                kinds[*index] = kind;
            }
            kinds
        })
    }

    /// Whether a premise `called` so reads what the plan
    /// [begins with](super::Planner::beginning_with).
    fn begins(&self, called: (Option<&str>, Option<&str>)) -> bool {
        let begins = self.costs.planner.begins.as_ref();
        begins.is_some_and(|the| called.0 == Some(the.as_str()))
    }

    /// Whether the premise at `index` reads facts.
    fn reads(&self, index: usize) -> bool {
        matches!(
            &self.costs.premises[index],
            Premise::Assert(
                Proposition::Attribute(_)
                    | Proposition::OptionalAttribute(_)
                    | Proposition::Concept(_)
            )
        )
    }

    /// The reads that `way`, which takes the one at `index` for `price`, has
    /// no reason not to take first: each finds the same entities by a value,
    /// in one relation, as that one does, and costs what it does. Two that find
    /// different ones are not two ways to begin one join: whichever is read
    /// later is read in full for each row of the other. They are told apart
    /// by their shape alone, which says nothing of how many facts either
    /// finds. That is known where the plan runs
    /// ([`Conjunction::others`](super::Conjunction::others)).
    ///
    /// The [`RIVALS`] that sort first, and none where a range moves what the
    /// premises cost: such a read waits for what bounds it.
    fn rivals(&self, way: &Way, index: usize, price: Price) -> Vec<usize> {
        if way.ranging || !self.finds_by_value(way, index) {
            return Vec::new();
        }
        let kind = |at: usize| {
            let rank = self.rank(way, at);
            let kind = (rank.any_relation, rank.several, rank.written, rank.latest);
            (kind, self.found(at))
        };
        let begun = kind(index);
        let mut rivals: Vec<usize> = way
            .tied(price)
            .filter(|at| *at != index && self.finds_by_value(way, *at) && kind(*at) == begun)
            .collect();
        rivals.sort_by(|one, other| self.compare(way, *one, *other));
        rivals.truncate(RIVALS);
        rivals
    }

    /// The variable the entities that the premise at `index` reads go to.
    fn found(&self, index: usize) -> Option<&str> {
        match &self.costs.premises[index] {
            Premise::Assert(Proposition::Attribute(query)) => query.of().name(),
            Premise::Assert(Proposition::Concept(query)) => query.terms.get("this")?.name(),
            _ => None,
        }
    }

    /// Whether the premise at `index` reads one relation by a value that is
    /// known, and finds which entities have it.
    fn finds_by_value(&self, way: &Way, index: usize) -> bool {
        let known = |term: Option<&Term<Any>>| term.is_some_and(|term| term.is_bound(&way.bound));
        match &self.costs.premises[index] {
            Premise::Assert(Proposition::Attribute(query)) => {
                query.the().as_constant().is_some()
                    && query.is().is_bound(&way.bound)
                    && !query.of().is_bound(&way.bound)
            }
            Premise::Assert(Proposition::Concept(query)) => {
                let field = query.predicate.attribute_field();
                field.is_some_and(|(name, _)| known(query.terms.get(name)))
                    && !known(query.terms.get("this"))
            }
            _ => false,
        }
    }

    /// How many comparisons, other than the premise at `index`, cannot run
    /// where `bound` is bound and can once that premise, which binds `binds`,
    /// is taken. Each holds
    /// a variable the premise binds, so of a long body only the holders of
    /// those are looked at, and not the whole for each premise tied at each
    /// step.
    fn enabled(&self, bound: &Environment, index: usize, binds: &Environment) -> usize {
        let enabled = |at: &usize| {
            // A comparison runs once both its sides are bound.
            let sides = compared(&self.costs.premises[*at]).filter(|_| *at != index);
            sides.is_some_and(|sides| {
                let mut names = sides.iter().flatten();
                let mut open = names.clone().filter(|name| !bound.contains(name));
                open.next().is_some()
                    && names.all(|name| bound.contains(name) || binds.contains(name))
            })
        };
        match self.holding(binds) {
            Some(held) => held.into_iter().filter(enabled).count(),
            None => (0..self.needs.len()).filter(enabled).count(),
        }
    }

    /// The first of `tied` ([`compare`](Self::compare)). A body of a thousand
    /// premises may be one tie at each step, so what each is ranked by is
    /// read once.
    fn first(&self, way: &Way, mut tied: impl Iterator<Item = usize>) -> Option<usize> {
        let mut first = tied.next()?;
        let mut least = self.rank(way, first);
        for at in tied {
            let rank = self.rank(way, at);
            let order = least.cmp(&rank);
            if order.then_with(|| self.stand(first, at)) == Ordering::Greater {
                (first, least) = (at, rank);
            }
        }
        Some(first)
    }

    /// Whether the ties of this plan may look `times` more at every premise
    /// of the body ([`ALTOGETHER`]), which is then taken as done. Each read
    /// a range moves is looked for among them all once more.
    fn afford(&self, times: usize) -> bool {
        let looks = times.saturating_mul(self.needs.len());
        let looks = looks.saturating_mul(1 + self.ranges);
        let left = self.left.get().checked_sub(looks);
        self.left.set(left.unwrap_or(self.left.get()));
        left.is_some()
    }

    /// What the `steps` premises planned after the one at `index` cost, each
    /// the cheapest of its turn.
    fn rest(&self, way: &Way, index: usize, steps: usize) -> u128 {
        let mut way = Way {
            offers: way.offers.clone(),
            bound: way.bound.clone(),
            turn: way.turn,
            ranging: way.ranging,
            looks: way.looks,
            ready: None,
        };
        self.take(&mut way, index);
        let mut rest: u128 = 0;
        for _ in 0..steps {
            let Some((cost, mut index, tie)) = way.least() else {
                break;
            };
            if tie && !self.idle(&way, way.tied(cost)) {
                index = self.first(&way, way.tied(cost)).unwrap_or(index);
            }
            rest = rest.saturating_add(cost.cost as u128);
            self.take(&mut way, index);
        }
        rest
    }

    /// Of `tied`, keep one of those that bind the same for the others.
    ///
    /// What the rest costs after either of two such premises differs in one
    /// thing: the other of them is still to run. A variable only one premise
    /// holds moves the cost of no other, so each of the two costs, from then
    /// on, what it costs with the shared ones bound, whenever it runs. The
    /// rest thus costs least after the one that would cost most later. A
    /// concept of many fields is a tie of all of them, and is settled so
    /// without going on from each.
    ///
    /// Where a range moves the costs of premises that hold none of its
    /// variables, all are kept.
    fn represent(&self, way: &Way, tied: &mut Vec<usize>) {
        if way.ranging {
            return;
        }
        // What each group binds for the others, and of the group the one
        // kept, with what it would cost later.
        let mut groups: Vec<(Environment, usize, Price)> = Vec::new();
        for at in tied.iter().copied() {
            let mut shared = Environment::new();
            for name in self.binds(way, at).iter() {
                if self.is_shared(name) {
                    shared.add(name);
                }
            }
            let mut bound = way.bound.clone();
            bound.absorb(&shared);
            let Offer::Costs(later, _) = self.cost(at, &bound) else {
                return;
            };
            match groups.iter_mut().find(|(binds, _, _)| *binds == shared) {
                Some((_, kept, most)) => {
                    let first = later.cmp(most).then_with(|| self.compare(way, *kept, at));
                    if first == Ordering::Greater {
                        (*kept, *most) = (at, later);
                    }
                }
                None => groups.push((shared, at, later)),
            }
        }
        *tied = groups.into_iter().map(|(_, kept, _)| kept).collect();
    }

    /// Whether more than one premise holds the variable `name`.
    fn is_shared(&self, name: &str) -> bool {
        match &self.holders {
            Some(holders) => holders.get(name).is_some_and(|held| held.len() > 1),
            None => {
                let mut held = self.needs.iter().filter(|it| it.any(|held| held == name));
                held.nth(1).is_some()
            }
        }
    }

    /// The premises that hold a variable of `binds`, each once and as they are
    /// listed, where the body is long enough to [know](Self::holders).
    fn holding(&self, binds: &Environment) -> Option<Vec<usize>> {
        let holders = self.holders.as_ref()?;
        let held = binds.iter().filter_map(|name| holders.get(name));
        let mut held: Vec<usize> = held.flatten().copied().collect();
        held.sort_unstable();
        held.dedup();
        Some(held)
    }

    fn exhaustive(&self) -> bool {
        #[cfg(test)]
        return self.exhaustive;
        #[cfg(not(test))]
        false
    }

    /// Whether none of `tied` binds a variable another premise holds, so
    /// that the rest costs the same after any of them.
    fn idle(&self, way: &Way, mut tied: impl Iterator<Item = usize>) -> bool {
        let reach = way.ranging || self.exhaustive();
        tied.all(|at| match &way.offers[at].offer {
            Offer::Costs(_, binds) if reach => binds.is_empty(),
            Offer::Costs(_, binds) => !binds.iter().any(|name| self.is_shared(name)),
            Offer::Taken | Offer::Waiting => true,
        })
    }

    /// The variables the premise at `index` binds where `way` has come to.
    fn binds(&self, way: &Way, index: usize) -> Environment {
        match &way.offers[index].offer {
            Offer::Costs(_, binds) => binds.clone(),
            Offer::Taken | Offer::Waiting => Environment::new(),
        }
    }

    /// Which of two premises sorts first: one that reads the relation it
    /// names before one that reads [any](Self::any_relation), then one that
    /// gives no more than a row for each before one that may give
    /// [several](Self::several), as every read after it is made for each row
    /// there is, then one of a [longer](Self::written) value written out,
    /// then one that reads by what was bound [latest](Rank::latest), then one
    /// of what the plan [begins with](Rank::begins). Then by what it is called,
    /// by its shape, then by where else the variables it holds occur. Two
    /// still tied swap under a renaming that leaves the body what it is, so
    /// the plans that go on from each read the same. Nothing asks what a
    /// variable is called ([`places`](Self::places)).
    fn compare(&self, way: &Way, one: usize, other: usize) -> Ordering {
        let ranks = self.rank(way, one).cmp(&self.rank(way, other));
        ranks.then_with(|| self.stand(one, other))
    }

    /// What [`compare`](Self::compare) looks at before it encodes anything.
    fn rank(&self, way: &Way, index: usize) -> Rank<'_> {
        #[cfg(test)]
        asked::rank();
        let several = self.several(&way.bound, index);
        let since = if several { way.offers[index].since } else { 0 };
        let called = self.called(index);
        Rank {
            any_relation: self.any_relation(index),
            several,
            written: Reverse(self.written(index)),
            latest: Reverse(since),
            begins: Reverse(self.begins(called)),
            called,
        }
    }

    /// The order of two premises of one [`Rank`].
    fn stand(&self, one: usize, other: usize) -> Ordering {
        let shapes = self.shape(one).cmp(self.shape(other));
        shapes.then_with(|| self.places()[one].own.cmp(&self.places()[other].own))
    }

    /// Whether the premise at `index` reads facts of whatever relation its
    /// variable admits, as a read of a collection's entries does. It costs
    /// what a read of one relation does, and reads each entry of its list for
    /// each row it is made for, so it is made last, for the rows that are left.
    fn any_relation(&self, index: usize) -> bool {
        match &self.costs.premises[index] {
            Premise::Assert(Proposition::Attribute(query)) => query.the().as_constant().is_none(),
            Premise::Assert(Proposition::Concept(query)) => {
                let field = query.predicate.attribute_field();
                field.is_some_and(|(name, field)| {
                    matches!(field.the(), The::Collection { .. })
                        && !(query.terms.get(&The::key_operand(name)))
                            .is_some_and(Term::is_constant)
                })
            }
            _ => false,
        }
    }

    /// Whether the premise at `index` may give several rows for one it is
    /// made for: it reads a relation of many values and finds the value, or
    /// reads every layer and finds which. A read of a concept does where a
    /// field of it does.
    fn several(&self, bound: &Environment, index: usize) -> bool {
        let read =
            match &self.costs.premises[index] {
                Premise::Assert(Proposition::Attribute(query)) => query,
                Premise::Assert(Proposition::OptionalAttribute(query)) => query.query(),
                Premise::Assert(Proposition::Concept(query)) => {
                    let found = |name| {
                        let value = query.terms.get(name);
                        value.is_none_or(|value| !value.is_bound(bound))
                    };
                    return query.predicate.with().iter().any(|(name, field)| {
                        field.cardinality() == Cardinality::Many && found(name)
                    });
                }
                _ => return false,
            };
        let finds_layer = read
            .layer()
            .name()
            .is_some_and(|layer| !bound.contains(layer));
        finds_layer || (read.cardinality() == Cardinality::Many && !read.is().is_bound(bound))
    }

    /// How long the value is that the premise at `index` reads a relation
    /// by, or nothing where it is a variable. Nothing here knows how many
    /// facts hold a value. The longer it is the more others there may be, so
    /// a title is taken to find fewer than a status, and a status than a
    /// truth value.
    fn written(&self, index: usize) -> usize {
        let is = match &self.costs.premises[index] {
            Premise::Assert(Proposition::Attribute(query)) => query.is(),
            Premise::Assert(Proposition::OptionalAttribute(query)) => query.query().is(),
            // A read of one relation, as a stored rule makes each of its own.
            Premise::Assert(Proposition::Concept(query)) => {
                let field = query.predicate.attribute_field();
                match field.and_then(|(name, _)| query.terms.get(name)) {
                    Some(is) => is,
                    None => return 0,
                }
            }
            _ => return 0,
        };
        match is {
            Term::Constant(Value::Boolean(_)) => 1,
            Term::Constant(Value::String(text)) => text.len().max(2),
            Term::Constant(Value::Bytes(bytes)) => bytes.len().max(2),
            Term::Constant(_) => size_of::<f64>(),
            Term::Variable { .. } => 0,
        }
    }

    /// Whether two premises are alike in all but the names of their
    /// variables.
    fn alike(&self, one: usize, other: usize) -> bool {
        self.called(one) == self.called(other)
            && self.shape(one) == self.shape(other)
            && self.places()[one].structure == self.places()[other].structure
    }

    /// What a premise is called: a read by the relation it names, also where it
    /// is made through a concept of that one relation, one of any other concept
    /// by its first field, a comparison by its own name. It tells most premises
    /// apart without encoding them.
    fn called(&self, index: usize) -> (Option<&str>, Option<&str>) {
        let Premise::Assert(proposition) = &self.costs.premises[index] else {
            return (None, None);
        };
        let the = match proposition {
            Proposition::Attribute(query) => query.the(),
            Proposition::OptionalAttribute(query) => query.query().the(),
            Proposition::Concept(query) => {
                if let Some((_, field)) = query.predicate.attribute_field()
                    && let The::Relation(relation) = field.the()
                {
                    return (Some(relation.as_str()), None);
                }
                let field = query.predicate.with().iter().next();
                return (None, field.map(|(name, _)| name));
            }
            Proposition::Constraint(constraint) => return (None, Some(constraint.name())),
            _ => return (None, None),
        };
        match the {
            Term::Constant(Value::Symbol(relation)) => (Some(relation.as_str()), None),
            _ => (None, None),
        }
    }

    fn shape(&self, index: usize) -> &[u8] {
        let shapes = self
            .shapes
            .get_or_init(|| vec![OnceCell::new(); self.needs.len()]);
        shapes[index].get_or_init(|| canonical::shape(&self.costs.premises[index]))
    }

    /// The [`Place`] of each premise: by its structure and, of several of one
    /// structure, by where the variables they hold stand
    /// ([`canonical::Body::stands`]). A body that has more ways to number its
    /// variables than are tried is no rule that compiles; the names decide in
    /// a query of one, so that it too has one plan however it is listed.
    fn places(&self) -> &[Place] {
        self.places.get_or_init(|| {
            let premises = self.costs.premises;
            let shapes = (0..premises.len()).map(|at| self.shape(at).to_vec());
            let body = canonical::Body::of(premises, shapes, self.scope);
            let structures = body.structure();
            let stands = match structures.iter().collect::<HashSet<_>>().len() {
                apart if apart == premises.len() => None,
                _ => body.stands(),
            };
            let stand = |name| match &stands {
                Some(stands) => (stands.get(name), None),
                None => (None, Some(name)),
            };
            let mut sorted: Vec<_> = structures
                .iter()
                .enumerate()
                .map(|(at, structure)| {
                    let held: Vec<_> = body.held(at).map(stand).collect();
                    (structure, held, at)
                })
                .collect();
            sorted.sort();
            let mut places = vec![Place::default(); premises.len()];
            let mut structure = 0;
            for (own, (kind, _, at)) in sorted.iter().enumerate() {
                if own > 0 && sorted[own - 1].0 != *kind {
                    structure += 1;
                }
                places[*at] = Place { structure, own };
            }
            places
        })
    }

    /// Plan the premise at `index` on `way`, and give the variables it
    /// binds. What the premises that hold one of them cost is asked again:
    /// the others cost what they did, or still cannot run.
    fn take(&self, way: &mut Way, index: usize) -> Environment {
        way.turn += 1;
        if let Some(ready) = &mut way.ready {
            ready.set(index, None);
        }
        let binds = match replace(&mut way.offers[index].offer, Offer::Taken) {
            Offer::Costs(_, binds) => binds,
            Offer::Taken | Offer::Waiting => Environment::new(),
        };
        if binds.is_empty() {
            return binds;
        }
        way.bound.absorb(&binds);
        let held = self.holding(&binds);
        match &held {
            Some(held) => held.iter().for_each(|at| way.offers[*at].since = way.turn),
            None => {
                for (needs, offered) in self.needs.iter().zip(&mut way.offers) {
                    if needs.any(|name| binds.contains(name)) {
                        offered.since = way.turn;
                    }
                }
            }
        }
        let bounded = self.bounded(way, &binds);
        match held {
            Some(held) if !way.ranging => {
                let open = self.opened(way, &held);
                let others = bounded.iter().copied();
                let others = others.filter(|at| held.binary_search(at).is_err());
                let among: Vec<usize> = held.iter().copied().chain(others).collect();
                self.ask(way, among.into_iter(), &bounded);
                self.sort_enabling(way, &open);
            }
            _ => self.ask(way, 0..self.needs.len(), &bounded),
        }
        binds
    }

    /// The premises whose key a variable of `binds` bounds, which cost less
    /// now though they hold none of it, in a plan that does not ask all.
    fn bounded(&self, way: &Way, binds: &Environment) -> Vec<usize> {
        if way.ranging || self.costs.relative.is_none() {
            return Vec::new();
        }
        let bounded = &self.windows().bounded;
        let found = binds.iter().filter_map(|name| bounded.get(name));
        let mut found: Vec<usize> = found.flatten().copied().collect();
        found.sort_unstable();
        found.dedup();
        found
    }

    /// What bounds the reads a range moves, by what is bound before the plan.
    /// Where that takes too many looks as well, every bound is waited for.
    fn windows(&self) -> &Windows {
        self.windows.get_or_init(|| {
            let premises = self.costs.premises;
            let mut by_key: HashMap<&str, Vec<&RelativeBound>> = HashMap::new();
            for range in self.costs.relative.into_iter().flatten() {
                by_key.entry(&range.key).or_default().push(range);
            }
            let open: Vec<usize> = (0..premises.len()).collect();
            let mut looks = Looks(WAITED);
            let mut windows = Windows {
                ranges: Vec::with_capacity(premises.len()),
                awaited: Vec::with_capacity(premises.len()),
                bounded: HashMap::new(),
            };
            for (index, premise) in premises.iter().enumerate() {
                let ranges: Vec<RelativeBound> = range_keys(premise)
                    .filter_map(|key| by_key.get(key))
                    .flatten()
                    .map(|range| (*range).clone())
                    .collect();
                let (_, values) = members(premise).unwrap_or_default();
                let mut awaited = ranges.clone();
                awaited.retain(|RelativeBound { other, .. }| {
                    let (needs, scope) = (&self.needs, self.scope);
                    !matches!(
                        supplying(other, index, &values, needs, &open, scope, &mut looks),
                        Ok(suppliers) if suppliers.is_empty()
                    )
                });
                for range in &ranges {
                    let bounded = windows.bounded.entry(range.other.clone()).or_default();
                    bounded.push(index);
                }
                windows.ranges.push(ranges);
                windows.awaited.push(awaited);
            }
            windows
        })
    }

    /// The one side still open of each comparison among `held`, whose other
    /// side the last turn bound: it now waits for that one alone.
    fn opened(&self, way: &mut Way, held: &[usize]) -> Environment {
        let mut open = Environment::new();
        let Some(ready) = way.ready.as_mut().filter(|_| self.compares) else {
            return open;
        };
        for sides in (held.iter()).filter_map(|at| compared(&self.costs.premises[*at])) {
            if let Some(side) = one_open(sides, &way.bound) {
                *ready.awaited.entry(side.to_string()).or_default() += 1;
                open.add(side);
            }
        }
        open
    }

    /// Sort again the premises that hold a variable of `open`.
    fn sort_enabling(&self, way: &mut Way, open: &Environment) {
        let Some(ready) = way.ready.as_mut().filter(|_| !open.is_empty()) else {
            return;
        };
        for index in self.holding(open).into_iter().flatten() {
            // What it sorts by besides is what it was: it binds and costs
            // the same.
            let Offer::Costs(_, binds) = &way.offers[index].offer else {
                continue;
            };
            let enabled = Reverse(self.enabling(binds, &ready.awaited));
            let key = ready.keys[index].map(|key| Key { enabled, ..key });
            ready.set(index, key);
        }
    }

    /// What the premise at `index` costs where `bound` is bound
    /// ([`Costs::of`]), in a plan that is not `ranging`.
    fn cost(&self, index: usize, bound: &Environment) -> Offer {
        let needs = &self.needs[index];
        if self.costs.relative.is_none() {
            return self.costs.of(index, needs, bound, None, None);
        }
        let windows = self.windows();
        let ranges = Some(windows.ranges[index].as_slice());
        let mut offer = self.costs.of(index, needs, bound, None, ranges);
        let premise = &self.costs.premises[index];
        if let Offer::Costs(price, _) = &mut offer
            && awaits_relative_bound(premise, bound, &windows.awaited[index])
        {
            price.cost = price.cost.saturating_add(AWAITED_RANGE_COST);
        }
        offer
    }

    /// Ask again what each of `among` still to plan costs where `way` has
    /// come to: of those that hold a variable its last turn bound, of those
    /// whose key it `bounded`, or of all where the plan is ranging.
    fn ask(&self, way: &mut Way, among: impl Iterator<Item = usize>, bounded: &[usize]) {
        // Where a range is, every premise still to plan is asked.
        let all = way.ranging;
        let open = |way: &Way, at: usize| {
            let Offered { offer, since } = &way.offers[at];
            !matches!(offer, Offer::Taken) && (all || *since == way.turn || bounded.contains(&at))
        };
        let Costs {
            premises,
            proved,
            relative,
            ..
        } = self.costs;
        let mut waits = None;
        if way.ranging {
            let open: Vec<usize> = (0..premises.len()).filter(|at| open(way, *at)).collect();
            let (needs, bound) = (&self.needs, &way.bound);
            match Waits::of(
                premises,
                needs,
                &open,
                bound,
                proved,
                relative,
                &mut way.looks,
            ) {
                Ok(known) => waits = known,
                Err(Exhausted) => {
                    way.ranging = false;
                    way.ready = self.ready(&way.bound);
                }
            }
        }
        for at in among {
            if !open(way, at) {
                continue;
            }
            #[cfg(test)]
            asked::note();
            way.offers[at].offer = match way.ranging {
                true => {
                    let (needs, bound) = (&self.needs[at], &way.bound);
                    self.costs.of(at, needs, bound, waits.as_ref(), relative)
                }
                false => self.cost(at, &way.bound),
            };
            if let Some(ready) = &mut way.ready {
                let key = self.key(&way.offers, &way.bound, at, ready);
                ready.set(at, key);
            }
        }
    }
}

/// The side of a comparison that is a variable `bound` does not hold, where
/// it is the only one.
fn one_open<'a>(sides: [Option<&'a str>; 2], bound: &Environment) -> Option<&'a str> {
    let open = |side: &&str| !bound.contains(side);
    match sides.map(|side| side.filter(open)) {
        [Some(one), Some(other)] => (one == other).then_some(one),
        [one, other] => one.or(other),
    }
}

/// How many premises a body is looked through for the holders of a variable:
/// more than all but few rules have. A longer one keeps them.
const SHORT: usize = 32;

fn short() -> usize {
    #[cfg(test)]
    if let Some(set) = limit::set() {
        return set;
    }
    SHORT
}

/// The premises that hold each variable, in the order they are listed.
fn holders(needs: &[Needs]) -> HashMap<String, Vec<usize>> {
    let mut holders: HashMap<String, Vec<usize>> = HashMap::new();
    for (at, needs) in needs.iter().enumerate() {
        needs.any(|name| {
            match holders.get_mut(name) {
                Some(held) if held.last() == Some(&at) => {}
                Some(held) => held.push(at),
                None => {
                    holders.insert(name.to_string(), vec![at]);
                }
            }
            false
        });
    }
    holders
}

/// Keep of `tied` those `cost` gives the least.
fn keep_least<Cost: Ord + Copy>(tied: &mut Vec<usize>, cost: impl Fn(usize) -> Cost) {
    let costs: Vec<Cost> = tied.iter().map(|at| cost(*at)).collect();
    let least = costs.iter().min().copied();
    let mut costs = costs.into_iter();
    tied.retain(|_| costs.next() == least);
}

/// Planning with nothing left out, in this thread.
#[cfg(test)]
pub(super) mod exhaustive {
    use std::cell::Cell;

    thread_local! {
        static ON: Cell<bool> = const { Cell::new(false) };
    }

    pub(super) fn on() -> bool {
        ON.with(Cell::get)
    }

    /// What `plan` plans, going on from every premise tied.
    pub fn planning<Plan>(plan: impl FnOnce() -> Plan) -> Plan {
        ON.with(|on| on.set(true));
        let planned = plan();
        ON.with(|on| on.set(false));
        planned
    }
}

/// Planning with another limit than [`SHORT`], in this thread.
#[cfg(test)]
pub(super) mod limit {
    use std::cell::Cell;

    thread_local! {
        static SET: Cell<Option<usize>> = const { Cell::new(None) };
    }

    pub(super) fn set() -> Option<usize> {
        SET.with(Cell::get)
    }

    /// What `work` gives with bodies of up to `premises` looked through.
    pub fn planning<Done>(premises: usize, work: impl FnOnce() -> Done) -> Done {
        SET.with(|set| set.set(Some(premises)));
        let done = work();
        SET.with(|set| set.set(None));
        done
    }
}

/// Planning with another limit than [`WAITED`], in this thread.
#[cfg(test)]
mod looks {
    use std::cell::Cell;

    thread_local! {
        static SET: Cell<Option<usize>> = const { Cell::new(None) };
    }

    pub(super) fn set() -> Option<usize> {
        SET.with(Cell::get)
    }

    /// What `work` gives where a plan looks at up to `premises` to tell what
    /// waits for a range.
    pub fn planning<Done>(premises: usize, work: impl FnOnce() -> Done) -> Done {
        SET.with(|set| set.set(Some(premises)));
        let done = work();
        SET.with(|set| set.set(None));
        done
    }
}

/// How many times planning asked a premise what it costs, in this thread.
#[cfg(test)]
pub(super) mod asked {
    use std::cell::Cell;

    thread_local! {
        static COUNT: Cell<usize> = const { Cell::new(0) };
        static RANKED: Cell<usize> = const { Cell::new(0) };
    }

    pub(super) fn rank() {
        RANKED.with(|ranked| ranked.set(ranked.get() + 1));
    }

    /// How many times `work` read what a premise sorts by.
    pub fn ranking<Done>(work: impl FnOnce() -> Done) -> usize {
        RANKED.with(|ranked| ranked.set(0));
        work();
        RANKED.with(Cell::get)
    }

    pub(super) fn note() {
        COUNT.with(|count| count.set(count.get() + 1));
    }

    /// How many `work` asked.
    pub fn counting<Done>(work: impl FnOnce() -> Done) -> usize {
        COUNT.with(|count| count.set(0));
        work();
        COUNT.with(Cell::get)
    }
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::super::Conjunction;
    use super::super::{Planner, relative_ranges};
    use super::{SHORT, asked, exhaustive, limit, looks};
    use crate::definition::text::value;
    use crate::definition::{Lowered, NamedDefinition};
    use crate::rule::DeduceDescriptor;
    use crate::type_system::unifier::{FEW, few};
    use crate::{DeductiveRule, Environment, Premise, Proposition, Value};
    use anyhow::Result;
    use serde_json::{Value as Json, json};
    use std::collections::BTreeSet;
    use std::collections::HashMap;

    /// A stream of numbers that is the same each run.
    struct Draw(u64);

    impl Draw {
        /// A number below `below`.
        fn below(&mut self, below: usize) -> usize {
            self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut mixed = self.0;
            mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            ((mixed ^ (mixed >> 31)) % below as u64) as usize
        }
    }

    fn var(name: &str) -> Json {
        json!({ "?": { "name": name } })
    }

    /// A read of a field: `kind` 0 for one value, 1 for many, 2 for one that
    /// may be missing and 3 for one that is with a value of its own then.
    fn field(kind: usize, relation: usize, of: &str, is: &str) -> Vec<Json> {
        let the = format!("test.order/r{relation}");
        let read = |cardinality: &str, optional: bool, is: Json| {
            json!({
                "assert": {
                    "the": { "symbol:": the }, "cardinality": cardinality, "optional": optional
                },
                "where": { "of": var(of), "is": is }
            })
        };
        match kind {
            0 => vec![read("one", false, var(is))],
            1 => vec![read("many", false, var(is))],
            2 => vec![read("one", true, var(is))],
            _ => {
                let held = format!("{is}-held");
                vec![
                    read("one", true, var(&held)),
                    json!({
                        "assert": "coalesce",
                        "where": { "source": var(&held), "fallback": var(of), "is": var(is) }
                    }),
                ]
            }
        }
    }

    /// The rule of the body `when`; `None` for one that is no rule.
    fn compiled(when: &[Json], unless: &[Json]) -> Option<DeductiveRule> {
        let rule: DeduceDescriptor = serde_json::from_value(json!({
            "deduce": [{
                "attribute": { "the": "test.order/out" }, "of": var("this"), "is": var("out")
            }],
            "when": when,
            "unless": unless
        }))
        .expect("a rule reads");
        let rule: DeductiveRule = rule.compile().ok()?;
        Some(rule)
    }

    /// The plans of the body `when` with nothing bound and with its subject
    /// bound, as the shortcuts leave them and as going on from every premise
    /// tied does. `None` for a body that is no rule.
    fn planned(when: &[Json], unless: &[Json]) -> Option<Vec<(Conjunction, Conjunction)>> {
        let rule = compiled(when, unless)?;
        let analysis = rule.analysis();
        let planner = || Planner::with_types(analysis.premises.clone(), analysis.types.clone());
        let mut plans = Vec::new();
        for bound in [&[][..], &["this"]] {
            let mut scope = Environment::new();
            for name in bound {
                scope.add(*name);
            }
            plans.push((
                planner().plan(&scope).ok()?,
                exhaustive::planning(|| planner().plan(&scope)).ok()?,
            ));
        }
        Some(plans)
    }

    /// A concept of many fields, each required, optional, with a default or
    /// of many values, is planned as it is when the rest is planned after
    /// each of the fields tied.
    #[dialog_common::test]
    fn it_plans_a_concept_of_many_fields_as_following_each_does() -> Result<()> {
        let mut draw = Draw(1);
        let mut compared = 0;
        for _ in 0..300 {
            let mut when = field(draw.below(2), 0, "this", "out");
            for at in 1..2 + draw.below(9) {
                when.extend(field(draw.below(4), at, "this", &format!("v{at}")));
            }
            let Some(plans) = planned(&when, &[]) else {
                continue;
            };
            for (shortcut, followed) in plans {
                assert_eq!(shortcut, followed, "{when:?}");
                compared += 1;
            }
        }
        assert!(compared > 500, "{compared} compared");
        Ok(())
    }

    /// So is a body whose premises share variables any way.
    #[dialog_common::test]
    fn it_plans_a_random_body_as_following_each_does() -> Result<()> {
        let mut draw = Draw(2);
        let names = ["this", "out", "a", "b", "c", "d"];
        let mut compared = 0;
        for _ in 0..1500 {
            let mut when = field(draw.below(2), 0, "this", "out");
            for at in 1..2 + draw.below(6) {
                let of = names[draw.below(names.len())];
                let is = match draw.below(3) {
                    0 => format!("v{at}"),
                    _ => names[draw.below(names.len())].to_string(),
                };
                when.extend(field(draw.below(4), draw.below(5), of, &is));
            }
            let mut unless = Vec::new();
            if draw.below(3) == 0 {
                let of = names[draw.below(names.len())];
                let is = names[draw.below(names.len())];
                unless = field(0, draw.below(5), of, is);
            }
            let Some(plans) = planned(&when, &unless) else {
                continue;
            };
            for (shortcut, followed) in plans {
                assert_eq!(shortcut, followed, "{when:?} unless {unless:?}");
                compared += 1;
            }
        }
        assert!(compared > 1000, "{compared} compared");
        Ok(())
    }

    /// Of a read of a collection's entries and one of a field, which cost the
    /// same, the field is read first: each entry is read for each row there is.
    #[dialog_common::test]
    fn it_reads_the_entries_of_a_collection_after_a_field_that_costs_the_same() -> Result<()> {
        let entries = json!({
            "assert": {
                "the": { "domain": "test.list", "keyed": "dictionary" },
                "cardinality": "many"
            },
            "where": { "of": var("this"), "is": var("held"), "key": var("key") }
        });
        let mut when = field(1, 0, "this", "out");
        when.push(entries);
        for _ in 0..2 {
            when.reverse();
            let plans = planned(&when, &[]).expect("the body is a rule");
            let (bound, _) = &plans[1];
            let places = bound.steps.iter().map(|step| match step.as_premise() {
                Premise::Assert(Proposition::Attribute(query)) => {
                    Some(query.the().as_constant().is_some())
                }
                _ => None,
            });
            let reads: Vec<bool> = places.flatten().collect();
            assert_eq!(reads, [true, false], "{:?}", bound.steps);
        }
        Ok(())
    }

    /// The relation `premise` reads, or nothing where it is no read of one.
    fn relation_of(premise: &Premise) -> String {
        let read = match premise {
            Premise::Assert(Proposition::Attribute(query)) => match query.the().as_constant() {
                Some(Value::Symbol(relation)) => Some(relation.to_string()),
                _ => None,
            },
            Premise::Assert(Proposition::Concept(query)) => {
                let field = query.predicate.attribute_field();
                field.map(|(_, field)| field.the().to_string())
            }
            _ => None,
        };
        read.unwrap_or_default()
    }

    /// The relations `when` reads in the order they are planned, whichever
    /// is listed first, where `scope` is bound.
    fn read_in_turn(when: Vec<Json>, scope: &[&str]) -> Result<Vec<String>> {
        let mut premises: Vec<Premise> = when
            .into_iter()
            .map(|premise| Ok(Premise::Assert(serde_json::from_value(premise)?)))
            .collect::<Result<_>>()?;
        let mut bound = Environment::new();
        for name in scope {
            bound.add(*name);
        }
        let mut plans = Vec::new();
        for _ in 0..premises.len() {
            premises.rotate_left(1);
            let plan = Planner::from(premises.clone()).plan(&bound)?;
            let reads = plan
                .steps
                .iter()
                .map(|step| relation_of(&step.as_premise()));
            plans.push(reads.collect::<Vec<_>>());
        }
        assert!(plans.iter().all(|plan| *plan == plans[0]), "{plans:?}");
        Ok(plans.swap_remove(0))
    }

    fn reading(the: &str, cardinality: &str, is: Json) -> Json {
        json!({
            "assert": { "the": { "symbol:": the }, "cardinality": cardinality },
            "where": { "of": var("this"), "is": is }
        })
    }

    /// Of reads that cost the same, one that finds one value is made before
    /// one that finds several, and before one that finds the layer it reads:
    /// each later read is made for every row they give.
    #[dialog_common::test]
    fn it_reads_one_value_before_several() -> Result<()> {
        let mut layered = reading("test/a", "one", var("note"));
        layered["where"]["in"] = var("layer");
        let when = vec![
            reading("test/b", "many", var("tag")),
            reading("test/z", "one", var("title")),
            layered,
        ];
        assert_eq!(
            read_in_turn(when, &["this"])?,
            ["test/z", "test/a", "test/b"]
        );
        Ok(())
    }

    /// Two reads of many values from one variable, each followed by a read
    /// from what it finds: the one started is followed before the other
    /// starts, whatever the relations are called. Both started first, every
    /// row of the one is joined with every row of the other. So it is for
    /// reads of relations and of concepts.
    #[dialog_common::test]
    fn it_follows_a_read_of_several_before_it_starts_another() -> Result<()> {
        let links = [("x", "p"), ("x", "q"), ("p", "c"), ("q", "c")];
        for concept in [false, true] {
            for (first, second, third, fourth) in permuted() {
                let letters = [first, second, third, fourth];
                let when: Vec<Premise> = links
                    .iter()
                    .zip(letters)
                    .map(|((of, is), letter)| {
                        let the = format!("test/{letter}");
                        let read = match concept {
                            true => json!({
                                "assert": { "with": {
                                    "v": { "the": the, "as": "Entity", "cardinality": "many" }
                                } },
                                "where": { "this": var(of), "v": var(is) }
                            }),
                            false => json!({
                                "assert": { "the": { "symbol:": the }, "cardinality": "many" },
                                "where": { "of": var(of), "is": var(is) }
                            }),
                        };
                        Ok(Premise::Assert(serde_json::from_value(read)?))
                    })
                    .collect::<Result<_>>()?;
                let mut scope = Environment::new();
                scope.add("x");
                let plan = Planner::from(when).plan(&scope)?;
                let bound: Vec<usize> = plan
                    .steps
                    .iter()
                    .map(|step| ["p", "q"].into_iter().filter(|it| step.env().contains(it)))
                    .map(Iterator::count)
                    .collect();
                // The other of `p` and `q` is bound by the third step.
                assert_eq!(bound, [0, 1, 1, 2], "{letters:?}, concept: {concept}");
            }
        }
        Ok(())
    }

    /// Every order of four letters.
    fn permuted() -> Vec<(char, char, char, char)> {
        let letters = ['a', 'b', 'c', 'd'];
        let mut orders = Vec::new();
        for one in letters {
            for two in letters {
                for three in letters {
                    for four in letters {
                        let mut all = [one, two, three, four];
                        all.sort_unstable();
                        if all == letters {
                            orders.push((one, two, three, four));
                        }
                    }
                }
            }
        }
        orders
    }

    /// Of reads by a value written out, the longer value is read by first.
    #[dialog_common::test]
    fn it_reads_by_the_longer_value_first() -> Result<()> {
        let when = vec![
            reading("test/a", "one", json!({ "boolean:": true })),
            reading("test/b", "one", json!({ "text:": "open" })),
            reading(
                "test/c",
                "one",
                json!({ "text:": "the title of a document" }),
            ),
        ];
        assert_eq!(read_in_turn(when, &[])?, ["test/c", "test/b", "test/a"]);
        Ok(())
    }

    /// A plan that begins with a relation reads it first of those its names
    /// alone order, as a relation or through a concept of it, and no sooner
    /// where something else tells them apart.
    #[dialog_common::test]
    fn it_begins_with_the_relation_it_is_told_to_where_only_names_decide() -> Result<()> {
        let read = |concept: bool, the: &str, is: Json| match concept {
            true => json!({
                "assert": { "with": { "field": { "the": the, "as": "text:" } } },
                "where": { "this": var("this"), "field": is }
            }),
            false => reading(the, "one", is),
        };
        let first = |one: Json, other: Json, begins: Option<&str>| -> Result<String> {
            let mut reads = [one, other];
            let mut found = Vec::new();
            for _ in 0..2 {
                reads.reverse();
                let premises = reads
                    .iter()
                    .map(|read| Ok(Premise::Assert(serde_json::from_value(read.clone())?)))
                    .collect::<Result<Vec<_>>>()?;
                let mut planner = Planner::from(premises);
                if let Some(the) = begins {
                    planner = planner.beginning_with(the.parse()?);
                }
                let mut bound = Environment::new();
                bound.add("this");
                let plan = planner.plan(&bound)?;
                found.push(relation_of(&plan.steps[0].as_premise()));
            }
            assert_eq!(found[0], found[1]);
            Ok(found.swap_remove(0))
        };
        for way in [false, true] {
            let begun = |begins, a: Json| {
                first(
                    read(way, "test/a", a),
                    read(way, "test/b", var("b")),
                    begins,
                )
            };
            assert_eq!(begun(None, var("a"))?, "test/a", "a concept: {way}");
            assert_eq!(
                begun(Some("test/b"), var("a"))?,
                "test/b",
                "a concept: {way}"
            );
            assert_eq!(
                begun(Some("test/c"), var("a"))?,
                "test/a",
                "a concept: {way}"
            );
            let written = begun(Some("test/b"), json!("a title"))?;
            assert_eq!(written, "test/a", "a concept: {way}");
        }
        Ok(())
    }

    /// A read of a concept of one relation, as a stored rule makes each of its
    /// own, stands where a read of the relation does: the one by the longer
    /// value first, and of two by values as long the same one, whatever the
    /// fields are called.
    #[dialog_common::test]
    fn it_orders_reads_of_a_concept_of_one_relation_as_reads_of_the_relation() -> Result<()> {
        let through = |field: &str, the: &str, is: Json| {
            json!({
                "assert": { "with": { field: { "the": the, "as": "text:" } } },
                "where": { "this": var("this"), field: is }
            })
        };
        for (one, other, first) in [
            ("open", "the title of a document", "test/b"),
            ("the title of a document", "open", "test/a"),
            ("open", "done", "test/a"),
        ] {
            let relations = vec![
                reading("test/a", "one", json!(one)),
                reading("test/b", "one", json!(other)),
            ];
            assert_eq!(read_in_turn(relations, &[])?[0], first);
            for (named, renamed) in [("m", "n"), ("n", "m")] {
                let concepts = vec![
                    through(named, "test/a", json!(one)),
                    through(renamed, "test/b", json!(other)),
                ];
                assert_eq!(read_in_turn(concepts, &[])?[0], first, "{named}, {renamed}");
            }
        }
        Ok(())
    }

    /// The steps of the plan of `atoms`, reads of one relation from a
    /// variable to another, with the variable 0 bound: each as the variables
    /// it reads, where variable `at` is called `v{names[at]}`.
    fn walked(atoms: &[(usize, usize)], names: &[usize]) -> Result<Vec<(usize, usize)>> {
        let called = |at: usize| format!("v{}", names[at]);
        let when: Vec<Json> = atoms
            .iter()
            .flat_map(|(of, is)| field(1, 0, &called(*of), &called(*is)))
            .collect();
        let premises: Vec<Premise> = when
            .into_iter()
            .map(|premise| Ok(Premise::Assert(serde_json::from_value(premise)?)))
            .collect::<Result<_>>()?;
        let mut scope = Environment::new();
        scope.add(called(0).as_str());
        let plan = Planner::from(premises).plan(&scope)?;
        let number = |premise: &Premise, slot: &str| {
            let name = premise.parameters().get(slot)?.name()?.to_string();
            names.iter().position(|at| format!("v{at}") == name)
        };
        let steps = plan.steps.iter().map(|step| {
            let premise = step.as_premise();
            Some((number(&premise, "of")?, number(&premise, "is")?))
        });
        steps
            .collect::<Option<_>>()
            .ok_or_else(|| anyhow::anyhow!("a step of no two variables"))
    }

    /// Whether some renumbering of the variables that keeps 0 and leaves
    /// `atoms` what they are takes the plan `one` to `other`.
    fn swaps(atoms: &[(usize, usize)], one: &[(usize, usize)], other: &[(usize, usize)]) -> bool {
        let mut to: HashMap<usize, usize> = HashMap::from([(0, 0)]);
        let mut from: HashMap<usize, usize> = HashMap::from([(0, 0)]);
        one.iter().zip(other).all(|(one, other)| {
            [(one.0, other.0), (one.1, other.1)].iter().all(|(a, b)| {
                *to.entry(*a).or_insert(*b) == *b && *from.entry(*b).or_insert(*a) == *a
            })
        }) && atoms
            .iter()
            .all(|(of, is)| atoms.contains(&(to[of], to[is])))
    }

    /// What a variable is called says nothing of what a plan reads: under
    /// any names a body has one plan, but for premises that swap under a
    /// renaming that leaves the body what it is. Rings, chains, stars and
    /// copies of them through one relation are where names once decided.
    #[dialog_common::test]
    fn it_plans_a_body_the_same_whatever_its_variables_are_called() -> Result<()> {
        let ring = |at: usize, size: usize| (0..size).map(move |i| (at + i, at + (i + 1) % size));
        let mut bodies: Vec<Vec<(usize, usize)>> = vec![
            // Two triangles beside a hexagon, none bound: refining alone does
            // not tell a premise of one from one of the other.
            [(0, 1)]
                .into_iter()
                .chain(ring(2, 3))
                .chain(ring(5, 3))
                .chain(ring(8, 6))
                .collect(),
        ];
        bodies.extend((2..7).map(|size| ring(0, size).collect()));
        let mut draw = Draw(3);
        for _ in 0..400 {
            let variables = 2 + draw.below(7);
            let mut atoms: Vec<(usize, usize)> = (1..variables)
                .map(|at| match (draw.below(at), draw.below(2)) {
                    (near, 0) => (near, at),
                    (near, _) => (at, near),
                })
                .collect();
            for _ in 0..draw.below(3) {
                atoms.push((draw.below(variables), draw.below(variables)));
            }
            atoms.sort();
            atoms.dedup();
            bodies.push(atoms);
        }
        for atoms in bodies {
            let variables = 1 + atoms.iter().map(|(of, is)| *of.max(is)).max().unwrap_or(0);
            let mut names: Vec<usize> = (0..variables).collect();
            let known = walked(&atoms, &names)?;
            for _ in 0..6 {
                for at in (1..variables).rev() {
                    names.swap(at, draw.below(at + 1));
                }
                let plan = walked(&atoms, &names)?;
                assert!(
                    swaps(&atoms, &known, &plan),
                    "{atoms:?}\n{known:?}\n{plan:?}, called {names:?}"
                );
            }
        }
        Ok(())
    }

    /// A body is planned the same in whatever order its premises are written,
    /// also one longer than the ties may look at in full.
    #[dialog_common::test]
    fn it_plans_a_body_the_same_whatever_order_it_is_written_in() -> Result<()> {
        let mut draw = Draw(4);
        let names = ["this", "out", "a", "b", "c", "d"];
        let mut compared = 0;
        for round in 0..400 {
            let long = round % 40 == 0;
            let mut when = field(draw.below(2), 0, "this", "out");
            for at in 1..if long { 60 } else { 2 + draw.below(7) } {
                let of = names[draw.below(names.len())];
                let is = match draw.below(3) {
                    0 => names[draw.below(names.len())].to_string(),
                    _ => format!("v{at}"),
                };
                when.extend(field(draw.below(4), at, of, &is));
            }
            let Some(rule) = compiled(&when, &[]) else {
                continue;
            };
            let analysis = rule.analysis();
            let mut premises: Vec<Premise> = analysis.premises().cloned().collect();
            let plan = |premises: Vec<Premise>| {
                Planner::with_types(premises, analysis.types.clone()).plan(&Environment::new())
            };
            let known = plan(premises.clone())?;
            for _ in 0..3 {
                for at in (1..premises.len()).rev() {
                    premises.swap(at, draw.below(at + 1));
                }
                assert_eq!(plan(premises.clone())?, known, "{when:?}");
                compared += 1;
            }
        }
        assert!(compared > 500, "{compared} compared");
        Ok(())
    }

    /// A body is typed and planned the same whether it is looked through, as a
    /// short one is, or the holders of each variable and what moved are kept,
    /// as for a long one: with comparisons, a sum, what must not hold, and
    /// ranges, and with as many premises and variables as the limits and one
    /// more and one less.
    #[dialog_common::test]
    fn it_types_and_plans_a_body_the_same_looked_through_and_kept() -> Result<()> {
        let mut draw = Draw(5);
        let names = ["this", "out", "a", "b", "c", "d"];
        let (mut compared, mut filtered) = (0, 0);
        let mut premises = BTreeSet::new();
        let mut variables = BTreeSet::new();
        for round in 0..1500 {
            // One in four is about as long as the limits. Most of its reads
            // have a variable of their own, which another reads by: one used
            // once is no variable of the rule.
            let long = round % 4 == 0;
            let length = match long {
                true => SHORT - 6 + draw.below(24),
                false => 2 + draw.below(8),
            };
            let mut when = field(draw.below(2), 0, "this", "out");
            let mut filters = 0;
            for at in 1..length {
                let of = names[draw.below(names.len())];
                let is = names[draw.below(names.len())];
                if long && draw.below(12) > 0 {
                    let near = format!("v{}", at.saturating_sub(1 + draw.below(2)));
                    let of = if at > 2 { near.as_str() } else { of };
                    when.extend(field(draw.below(3), at, of, &format!("v{at}")));
                    continue;
                }
                match draw.below(6) {
                    0 => {
                        let compare = ["<", "<=", ">", ">="][draw.below(4)];
                        let with = match draw.below(2) {
                            0 => json!(draw.below(9)),
                            _ => var(is),
                        };
                        let sides = json!({ "of": var(of), "with": with });
                        when.push(json!({ "assert": compare, "where": sides }));
                        filters += 1;
                    }
                    1 => {
                        let cells = json!({ "of": var(of), "with": 1, "is": var(is) });
                        when.push(json!({ "assert": "math/sum", "where": cells }));
                    }
                    _ => when.extend(field(draw.below(4), at, of, is)),
                }
            }
            let mut unless = Vec::new();
            if draw.below(4) == 0 {
                let of = names[draw.below(names.len())];
                unless = field(0, 20, of, names[draw.below(names.len())]);
            }
            let rule = compiled(&when, &unless);
            let [kept, looked] = [0, usize::MAX].map(|most| {
                limit::planning(most, || few::typing(most, || compiled(&when, &unless)))
            });
            let types = |rule: &Option<DeductiveRule>| {
                let rule = rule.as_ref();
                rule.map(|rule| rule.analysis().types.clone())
            };
            assert_eq!(types(&rule), types(&kept), "{when:?} unless {unless:?}");
            assert_eq!(types(&rule), types(&looked), "{when:?} unless {unless:?}");
            let Some(rule) = rule else {
                continue;
            };
            let analysis = rule.analysis();
            premises.insert(analysis.premises.len());
            variables.insert(analysis.types.iter().count());
            for bound in ["other", "this", "a"] {
                let mut scope = Environment::new();
                scope.add(bound);
                let plan = || {
                    let (premises, types) = (analysis.premises.clone(), analysis.types.clone());
                    Planner::with_types(premises, types).plan(&scope)
                };
                let planned = plan()?;
                for most in [0, usize::MAX] {
                    let other = limit::planning(most, plan)?;
                    assert_eq!(planned, other, "{when:?} unless {unless:?}");
                }
            }
            compared += 1;
            filtered += usize::from(filters > 0);
        }
        assert!(compared > 300, "{compared} compared");
        assert!(filtered > 50, "{filtered} with a comparison");
        for at in SHORT - 1..=SHORT + 1 {
            assert!(premises.contains(&at), "of {premises:?} premises");
        }
        for at in FEW - 1..=FEW + 1 {
            assert!(variables.contains(&at), "of {variables:?} variables");
        }
        Ok(())
    }

    /// What planning looks at grows with a body and not with its square: a
    /// premise is asked again only where what was bound is a variable it
    /// holds. Asking each premise at each step made a rule of a thousand
    /// quotients a million questions (#2249).
    #[dialog_common::test]
    fn it_asks_a_premise_again_only_where_a_variable_it_holds_is_bound() {
        let asked = |fields: usize| {
            let mut when = Vec::new();
            for at in 0..fields {
                // Two reads joined by a variable of their own.
                let (joined, is) = (format!("j{at}"), format!("v{at}"));
                when.extend(field(0, 2 * at, "this", &joined));
                when.extend(field(0, 2 * at + 1, &joined, &is));
            }
            when.extend(field(0, 2 * fields, "this", "out"));
            let premises = when.len();
            let plans = {
                let rule = compiled(&when, &[]).expect("a rule");
                asked::counting(|| rule.plan(&Environment::new()))
            };
            (plans, premises)
        };
        let (few, _) = asked(20);
        let (many, premises) = asked(80);
        assert!(many <= 5 * few, "{few} asked, then {many}");
        assert!(many < premises * premises, "{many} of {premises} premises");
    }

    /// A body whose reads all cost the same is one tie at each step. What the
    /// next is chosen by is read of a premise when it changes, and not of
    /// every premise left at each step: that made the plan of a rule of 300 KB
    /// take seconds (#2827). So is how many comparisons a premise lets run.
    #[dialog_common::test]
    fn it_ranks_a_premise_again_only_where_what_it_sorts_by_changes() {
        let ranked = |fields: usize, compares: bool| {
            let mut when = Vec::new();
            for at in 0..fields {
                let (joined, is) = (format!("j{at}"), format!("v{at}"));
                when.extend(field(0, 2 * at, "this", &joined));
                when.extend(field(0, 2 * at + 1, &joined, &is));
                if compares {
                    let sides = json!({ "of": var(&joined), "with": var(&is) });
                    when.push(json!({ "assert": "<", "where": sides }));
                }
            }
            when.extend(field(0, 2 * fields, "this", "out"));
            let premises = when.len();
            let rule = compiled(&when, &[]).expect("a rule");
            let ranked = asked::ranking(|| rule.plan(&Environment::new()));
            (ranked, premises)
        };
        for compares in [false, true] {
            let (ranked, premises) = ranked(400, compares);
            assert!(
                ranked < 10 * premises,
                "{ranked} ranked of {premises} premises"
            );
        }
    }

    /// Of a body of windows over lists, each bounded by a fact of another
    /// entity than the list is of, no list is read while its bound is still to
    /// be read: neither where the plan tells at each turn what waits, nor from
    /// where that takes too many looks. Every premise is planned once, where
    /// what it needs is bound.
    #[dialog_common::test]
    fn it_plans_a_body_of_many_windows() {
        for (windows, most) in [(1, super::WAITED), (1, 0), (12, 0), (60, super::WAITED)] {
            let mut when = String::from("(_ dialog/claim-one {:the :a/z :of ?0 :is ?1})");
            for at in 0..windows {
                let [holder, list, key, entry, low] = [2, 3, 4, 5, 6].map(|it| it + 5 * at);
                when += &format!(
                    "(_ dialog/claim-one {{:the :a/list{at} :of ?{holder} :is ?{list}}})
                     (_ dialog/claim-one
                        {{:the {{:domain :a.log{at} :name ?{key}}} :of ?{list} :is ?{entry}}})
                     (_ dialog/claim-one {{:the :a/low{at} :of ?0 :is ?{low}}})
                     (?{low} dialog/< ?{key})"
                );
            }
            let head = "(_ dialog/claim-one {:the :c/d :of ?0 :is true})";
            let text = format!("(deduce {{:version \"1\" :when #{{{when}}} :assert #{{{head}}}}})");
            let named = NamedDefinition::of(&value(&text)).expect("a definition");
            let Ok(Lowered::Deduce(rule)) = named.lower() else {
                panic!("a rule that deduces");
            };
            let premises = rule.analysis().premises.clone();
            let ranges = relative_ranges(&premises).expect("comparisons");
            let mut this = Environment::new();
            this.add("this");
            for scope in [&Environment::new(), &this] {
                let plan = looks::planning(most, || rule.plan(scope));
                assert_eq!(plan.steps.len(), premises.len());
                let mut lists = 0;
                for step in &plan.steps {
                    let premise = step.as_premise();
                    assert!(premise.feasible(step.env()).is_ok());
                    lists += super::range_keys(&premise).count();
                    assert!(
                        !super::awaits_relative_bound(&premise, step.env(), &ranges),
                        "of {windows} windows, {premise} is read before its bound"
                    );
                }
                assert_eq!(lists, windows);
            }
        }
    }
}
