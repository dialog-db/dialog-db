//! What the layer two optional reads share may be.
//!
//! An optional read keeps the entity it finds nothing of. Where it names the
//! layer it reads by a variable and runs before anything binds the variable,
//! it reads every layer, and binds the variable to the one it found a fact
//! in, or to none. So of two such reads of one variable, the first says what
//! layer the second is read in: a person with a nickname and no email has the
//! one where the nickname is read first, and neither where the email is.
//!
//! Another premise has to bind the variable then, and the reads wait for that
//! one ([`Planner`](crate::planner::Planner)). A rule in which only optional
//! reads bind it is refused when its writer compiles it, and one a peer
//! stored is set aside as any that does not compile
//! ([`TypeError::Unsettled`](crate::error::TypeError::Unsettled)).
//!
//! A read is optional as the plan runs it: one whose value another premise
//! takes only where it is there is a plain read, and binds what it names. The
//! cause of a fact, and whether it was deduced, are compared and not read by,
//! so two reads that share a variable for either join on it in every order.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ptr;
use std::rc::Rc;

use thiserror::Error;

use crate::Environment;
use crate::attribute::Relation;
use crate::concept::descriptor::ConceptFieldDescriptor;
use crate::concept::query::ConceptQuery;
use crate::constraint::Constraint;
use crate::corpus::Value;
use crate::error::TypeError;
use crate::planner::{Needs, apply_types};
use crate::premise::Premise;
use crate::proposition::Proposition;
use crate::rule::canonical::distinct;
use crate::rule::types::TypeEnv;
use crate::term::Term;

/// Which layer a variable is goes by which of two optional reads runs first.
/// See the [module](self).
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error(
    "{} is the layer of a fact that may be missing, and only the reads of {first} and of {second}, \
     which both may find none, say which: it would go by which is read first. Bind it by another \
     premise, or use two variables",
    self.variables()
)]
pub struct UnsettledError {
    /// The variable, or those an equality ties, in order.
    pub names: Vec<String>,
    /// The relation one of the two reads.
    pub first: String,
    /// The relation the other reads.
    pub second: String,
}

impl UnsettledError {
    /// The variables as they are written, `?layer`.
    pub fn variables(&self) -> String {
        let named: Vec<_> = self.names.iter().map(|name| format!("?{name}")).collect();
        named.join(" = ")
    }
}

/// The layer of an optional read, where a variable names it.
pub(crate) struct Asked<'a> {
    /// Its name.
    pub(crate) name: &'a str,
    /// The relation read.
    the: String,
}

/// The variables that name the layers of the optional reads of `premise`.
pub(crate) fn asked(premise: &Premise) -> Vec<Asked<'_>> {
    let Premise::Assert(proposition) = premise else {
        return Vec::new();
    };
    match proposition {
        Proposition::OptionalAttribute(optional) => {
            let query = optional.query();
            let asked = query.layer().name().map(|name| Asked {
                name,
                the: relation(query.the()),
            });
            asked.into_iter().collect()
        }
        Proposition::Concept(query) => layers(query),
        _ => Vec::new(),
    }
}

/// The relation `the` names, or the variable that is one.
fn relation(the: &Term<Relation>) -> String {
    match (the.as_constant(), the.name()) {
        (Some(Value::Symbol(the)), _) => the.to_string(),
        (_, Some(name)) => format!("?{name}"),
        _ => "_".to_string(),
    }
}

/// The variables that are the layers of the fields `query` reads where they
/// may be missing, but of one a field that is always there is read in too.
fn layers(query: &ConceptQuery) -> Vec<Asked<'_>> {
    let widens = query.widens();
    let fields = query.predicate.with();
    // The layer first: most fields name none, and are not asked more.
    let slot = |field: &ConceptFieldDescriptor| {
        let layer = field.descriptor().layer().and_then(Term::name);
        layer.map(str::to_string)
    };
    let settled: BTreeSet<String> = fields
        .iter()
        .filter(|(_, field)| !widens && !field.is_optional())
        .filter_map(|(_, field)| slot(field))
        .collect();
    fields
        .iter()
        .filter_map(|(_, field)| {
            let slot = slot(field).filter(|slot| !settled.contains(slot))?;
            Some(Asked {
                name: query.terms.get(&slot)?.name()?,
                the: field.the().to_string(),
            })
        })
        .collect()
}

/// Refuses `premises`, lowered and typed by `types`, where an answer goes by
/// which of two optional reads runs first.
///
/// It takes the premises as the planner does, each once it can run, and an
/// optional read last where another premise names what it asks for. Where only
/// such reads are left, one is refused beside another whose run would bind
/// what it asks for.
pub(crate) fn check(premises: &[Premise], types: &TypeEnv) -> Result<(), TypeError> {
    if premises.iter().map(|it| asked(it).len()).sum::<usize>() < 2 {
        return Ok(());
    }
    // A premise written twice is the premise once.
    let premises = premises.iter().cloned();
    let premises = distinct(premises.map(|it| apply_types(it, types)).collect())?;
    let left: Vec<Left<'_>> = premises.iter().map(Left::of).collect();
    Ok(settle(&mut Search::over(&left))?)
}

/// Runs what `search` holds, and refuses the first two by what they read of
/// which the one says what the other finds, however the premises are ordered.
fn settle<'a>(search: &mut Search<'a>) -> Result<(), UnsettledError> {
    let asking = Asking::over(search.left);
    // What can run and waits.
    let mut waiting: BTreeSet<usize> = BTreeSet::new();
    let mut next: Vec<usize> = (0..search.left.len()).collect();
    loop {
        waiting.extend(search.run(next).waiting);
        waiting.retain(|at| !search.gone[*at]);
        if waiting.is_empty() {
            return Ok(());
        }
        if let Some(error) = undecided(search, &asking, &waiting) {
            return Err(error);
        }
        // None of them decides what another finds, so they run in any order.
        next = Vec::new();
        for at in &waiting {
            search.take(*at, &mut next, &mut Trail::default());
        }
    }
}

/// A premise of a rule, with what the search asks of it.
struct Left<'a> {
    premise: &'a Premise,
    needs: Needs,
    asked: Vec<Asked<'a>>,
    /// The names it asks for twice.
    twice: BTreeSet<&'a str>,
}

impl<'a> Left<'a> {
    fn of(premise: &'a Premise) -> Self {
        let asked = asked(premise);
        let mut once = BTreeSet::new();
        let names = asked.iter().map(|it| it.name);
        Left {
            premise,
            needs: Needs::of(premise),
            twice: names.filter(|name| !once.insert(*name)).collect(),
            asked,
        }
    }

    /// What it asks for that `bound` does not hold.
    fn open(&self, bound: &Environment) -> impl Iterator<Item = &Asked<'a>> {
        self.asked.iter().filter(|it| !bound.contains(it.name))
    }

    fn equates(&self) -> bool {
        matches!(
            self.premise,
            Premise::Assert(Proposition::Constraint(Constraint::Equality(_)))
        )
    }
}

/// The premises that have not run, and what those that have bind.
///
/// Running one looks again only at the premises it may let run, and is taken
/// back by its [`Trail`]. So what follows from one premise costs what it
/// reaches, and not the rule once more for each premise reached.
struct Search<'a> {
    left: &'a [Left<'a>],
    /// Which have run, or are held out.
    gone: Vec<bool>,
    bound: Environment,
    /// The premises that hold a variable.
    holding: HashMap<&'a str, Vec<usize>>,
    /// The variables each premise names, for which a read that asks for one
    /// waits: none of a negation, which runs once they are bound.
    names: Vec<BTreeSet<&'a str>>,
    /// How many that have not run name a variable.
    naming: HashMap<&'a str, usize>,
    /// How often a premise was looked at: to ask whether it can run, whether
    /// it ties two variables, or whether it asks for what another binds.
    steps: usize,
}

/// What a run did, to take it back.
#[derive(Default)]
struct Trail {
    gone: Vec<usize>,
    bound: Vec<String>,
    /// The premises it met that can run and wait for another.
    waiting: Vec<usize>,
}

impl<'a> Search<'a> {
    fn over(left: &'a [Left<'a>]) -> Self {
        let mut holding: HashMap<&'a str, Vec<usize>> = HashMap::new();
        let mut naming: HashMap<&'a str, usize> = HashMap::new();
        let mut names = Vec::with_capacity(left.len());
        for (at, it) in left.iter().enumerate() {
            let held: BTreeSet<&str> = it.needs.held().collect();
            for name in held {
                holding.entry(name).or_default().push(at);
            }
            let named: BTreeSet<&str> = match it.premise {
                Premise::Unless(_) => BTreeSet::new(),
                Premise::Assert(_) => it.needs.names().collect(),
            };
            for name in &named {
                *naming.entry(name).or_default() += 1;
            }
            names.push(named);
        }
        Search {
            left,
            gone: vec![false; left.len()],
            bound: Environment::new(),
            holding,
            names,
            naming,
            steps: 0,
        }
    }

    /// What the premise at `at` binds, where it can run.
    fn binds(&mut self, at: usize) -> Option<Environment> {
        self.steps += 1;
        self.left[at].needs.feasible(&self.bound).ok()
    }

    /// Whether the premise at `at` waits for another that names what it asks
    /// for. A read that asks for one thing twice waits for itself.
    fn waits(&self, at: usize) -> bool {
        let it = &self.left[at];
        it.open(&self.bound).any(|asked| {
            let own = usize::from(self.names[at].contains(asked.name));
            it.twice.contains(asked.name)
                || self.naming.get(asked.name).is_some_and(|all| *all > own)
        })
    }

    /// Runs each of `next` that can run and waits for no other, and all that
    /// can run after them.
    fn run(&mut self, mut next: Vec<usize>) -> Trail {
        let mut trail = Trail::default();
        while let Some(at) = next.pop() {
            if self.gone[at] || self.binds(at).is_none() {
                continue;
            }
            match self.waits(at) {
                true => trail.waiting.push(at),
                false => self.take(at, &mut next, &mut trail),
            }
        }
        trail
    }

    /// Runs the premise at `at`, which can run, and adds those to look at
    /// again to `next`.
    fn take(&mut self, at: usize, next: &mut Vec<usize>, trail: &mut Trail) {
        let binds = self.binds(at).unwrap_or_default();
        for name in binds.iter().filter(|name| !self.bound.contains(name)) {
            trail.bound.push(name.to_string());
        }
        self.bound.absorb(&binds);
        for name in binds.iter() {
            next.extend(self.holding.get(name).into_iter().flatten());
        }
        self.hold_out(at, next, trail);
    }

    /// Takes the premise at `at` out without running it, and adds to `next`
    /// what waited for it alone.
    fn hold_out(&mut self, at: usize, next: &mut Vec<usize>, trail: &mut Trail) {
        self.gone[at] = true;
        trail.gone.push(at);
        for name in &self.names[at] {
            let Some(all) = self.naming.get_mut(name) else {
                continue;
            };
            *all -= 1;
            if *all < 2 && !self.bound.contains(name) {
                next.extend(self.holding.get(name).into_iter().flatten());
            }
        }
    }

    /// Takes back what `trail` says was done.
    fn undo(&mut self, trail: Trail) {
        for name in &trail.bound {
            self.bound.remove(name);
        }
        for at in trail.gone {
            self.gone[at] = false;
            for name in &self.names[at] {
                *self.naming.entry(name).or_default() += 1;
            }
        }
    }

    /// Runs those at `first`, whatever they wait for, and all that can run
    /// after them without the one at `held`. What that binds is given to
    /// `then`, and all of it taken back.
    fn after<T>(
        &mut self,
        first: &[usize],
        held: Option<usize>,
        then: impl FnOnce(&mut Self, &[String]) -> T,
    ) -> T {
        let (mut next, mut trail) = (Vec::new(), Trail::default());
        if let Some(at) = held {
            self.hold_out(at, &mut next, &mut trail);
        }
        for at in first {
            self.take(*at, &mut next, &mut trail);
        }
        let ran = self.run(next);
        trail.gone.extend(ran.gone);
        trail.bound.extend(ran.bound);
        let said = then(self, &trail.bound);
        self.undo(trail);
        said
    }
}

/// A refusal, by what orders it before another: what the two read, and the
/// variables.
type Words<'a> = (&'a str, &'a str, BTreeSet<&'a str>);

/// Two that have not run, one of them of `waiting`, the reads that can run, of
/// which the one would bind what the other asks for, and the other can run
/// without it: the first such two by what they read.
///
/// A premise is one of `waiting` in one round alone, and is held against the
/// reads that ask for what running it binds, not against every read left. Two
/// are tried only where their refusal comes before the first found so far.
fn undecided<'a>(
    search: &mut Search<'a>,
    asking: &Asking<'a>,
    waiting: &BTreeSet<usize>,
) -> Option<UnsettledError> {
    let left = search.left;
    let mut ties = Ties::default();
    let mut ones: Vec<usize> = waiting.iter().copied().collect();
    ones.sort_by_key(|at| left[*at].asked.iter().map(|it| &it.the).min());
    let mut found: Option<Words<'_>> = None;
    for one in ones {
        // Its refusals name a relation it reads and a variable asked for, so
        // none comes before that of the least it reads beside the least any
        // reads, in the least variable.
        let own = left[one].asked.iter().map(|it| it.the.as_str()).min();
        if let Some((found, own)) = found.as_ref().zip(own)
            && let Some((least, name)) = asking.least
            && *found <= (least, own, BTreeSet::from([name]))
        {
            break;
        }
        // Those that cannot run yet, and may without the one.
        let mut later: Vec<(usize, Words<'_>)> = Vec::new();
        let open: Vec<&Asked<'_>> = left[one].open(&search.bound).collect();
        for asked in open {
            if left[one].twice.contains(asked.name) {
                let words = ties.words(&left[one], asked, search);
                if found.as_ref().is_none_or(|found| words < *found) {
                    found = Some(words);
                }
            }
        }
        let settled = search.after(&[one], None, |_, bound| bound.to_vec());
        for name in &settled {
            for (_, reads) in asking.of.get(name.as_str()).into_iter().flatten() {
                search.steps += 1;
                let gone = &search.gone;
                let reads = reads.iter().filter(|(at, _)| *at != one && !gone[*at]);
                let reads: Vec<(usize, &Asked<'_>)> = reads.copied().collect();
                let Some((_, asked)) = reads.first() else {
                    continue;
                };
                // Reads of one relation that ask for one variable are refused
                // in the same words.
                let words = ties.words(&left[one], asked, search);
                if found.as_ref().is_some_and(|found| *found <= words) {
                    continue;
                }
                if reads.iter().any(|(at, _)| waiting.contains(at)) {
                    found = Some(words);
                } else {
                    later.extend(reads.iter().map(|(at, _)| (*at, words.clone())));
                }
            }
        }
        later.sort_by(|a, b| a.1.cmp(&b.1));
        later.retain(|(_, words)| found.as_ref().is_none_or(|found| words < found));
        if later.is_empty() {
            continue;
        }
        let rest: Vec<usize> = waiting.iter().copied().filter(|at| *at != one).collect();
        let first = search.after(&rest, Some(one), |search, _| {
            later.into_iter().find(|(at, _)| {
                search.gone[*at]
                    || search.binds(*at).is_some()
                    // Nor does another wait for the read that is asked about.
                    || search.after(&[], Some(*at), |search, _| search.binds(*at).is_some())
            })
        });
        if let Some((_, words)) = first {
            found = Some(words);
        }
    }
    found.map(|(first, second, names)| UnsettledError {
        names: names.into_iter().map(String::from).collect(),
        first: first.to_string(),
        second: second.to_string(),
    })
}

/// The reads that ask for each variable, by the relation they read.
#[derive(Default)]
struct Asking<'a> {
    of: HashMap<&'a str, BTreeMap<&'a str, Vec<(usize, &'a Asked<'a>)>>>,
    /// The least relation any of them reads, and the least variable.
    least: Option<(&'a str, &'a str)>,
}

impl<'a> Asking<'a> {
    fn over(left: &'a [Left<'a>]) -> Self {
        let mut asking = Asking::default();
        for (at, it) in left.iter().enumerate() {
            for asked in &it.asked {
                let of = asking.of.entry(asked.name).or_default();
                of.entry(asked.the.as_str()).or_default().push((at, asked));
                let (the, name) = (asked.the.as_str(), asked.name);
                let least = asking.least.unwrap_or((the, name));
                asking.least = Some((least.0.min(the), least.1.min(name)));
            }
        }
        asking
    }
}

/// The variables equalities that have not run tie to each that is asked for,
/// found where a refusal needs the words.
#[derive(Default)]
struct Ties<'a>(HashMap<&'a str, Rc<BTreeSet<&'a str>>>);

impl<'a> Ties<'a> {
    fn of(&mut self, name: &'a str, search: &mut Search<'a>) -> Rc<BTreeSet<&'a str>> {
        if let Some(tied) = self.0.get(name) {
            return tied.clone();
        }
        let (tied, each) = Self::to(name, search);
        let tied = Rc::new(tied);
        // Tied each to each, they are found once for all of them.
        for name in tied.iter().filter(|_| each) {
            self.0.insert(*name, tied.clone());
        }
        self.0.insert(name, tied.clone());
        tied
    }

    /// The variables that are said once `name` is, and whether each of them
    /// says the others too, as where every equality is of two variables.
    fn to(name: &'a str, search: &mut Search<'a>) -> (BTreeSet<&'a str>, bool) {
        let mut tied = BTreeSet::from([name]);
        let mut each = true;
        let mut next = vec![name];
        let mut bound = search.bound.clone();
        while let Some(name) = next.pop() {
            bound.add(name);
            for at in search.holding.get(name).into_iter().flatten() {
                let it = &search.left[*at];
                search.steps += 1;
                if search.gone[*at] || !it.equates() || it.needs.feasible(&bound).is_err() {
                    continue;
                }
                each &= it
                    .needs
                    .held()
                    .all(|name| it.needs.names().any(|it| it == name));
                let binds = it.needs.held().filter(|name| !bound.contains(name));
                next.extend(binds.filter(|name| tied.insert(name)));
            }
        }
        (tied, each)
    }

    /// The refusal of a read that asks for `asked`, which `one` would bind.
    fn words(
        &mut self,
        one: &'a Left<'a>,
        asked: &'a Asked<'a>,
        search: &mut Search<'a>,
    ) -> Words<'a> {
        let tied = self.of(asked.name, search);
        let tied = |it: &&Asked<'_>| tied.contains(it.name);
        let bound = &search.bound;
        let mut names: BTreeSet<&str> = one.open(bound).filter(tied).map(|it| it.name).collect();
        names.insert(asked.name);
        // What the one reads: for a read that asks twice, the other of the two.
        let same = one.open(bound).filter(tied).find(|it| !ptr::eq(*it, asked));
        let reads = same.or(one.asked.first()).map_or("", |it| it.the.as_str());
        let the = asked.the.as_str();
        (the.min(reads), the.max(reads), names)
    }
}

#[cfg(test)]
mod tests;
