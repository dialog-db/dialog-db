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
use crate::negation::Negation;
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

/// Refuses `query` where two of its fields that may both be missing are read
/// in one layer that nothing says. It is said by the caller, a constant or a
/// variable `bound` holds, or by a field that is always there.
///
/// A field nothing is asked of says no layer that is not asked for either, and
/// is not to be read there: `true` where one would be, beside another.
pub(crate) fn alone(
    query: &ConceptQuery,
    bound: impl Fn(&str) -> bool,
) -> Result<bool, UnsettledError> {
    let optional = |field: &ConceptFieldDescriptor| {
        field.is_optional() && field.descriptor().layer().and_then(Term::name).is_some()
    };
    // Most concepts have no such field, and every read of one comes here.
    let fields = query.predicate.with();
    if query.widens() || fields.iter().filter(|(_, it)| optional(it)).count() < 2 {
        return Ok(false);
    }
    let slot = |field: &ConceptFieldDescriptor| {
        let layer = field.descriptor().layer().and_then(Term::name);
        layer.map(str::to_string)
    };
    let settled: BTreeSet<String> = fields
        .iter()
        .filter(|(_, field)| !field.is_optional())
        .filter_map(|(_, field)| slot(field))
        .collect();
    // The relations read in each layer, by the variable the caller gives it
    // or by the slot's own name.
    let mut reads: BTreeMap<(bool, String), Vec<String>> = BTreeMap::new();
    let mut unasked: BTreeMap<String, usize> = BTreeMap::new();
    for (name, field) in fields.iter().filter(|(_, field)| field.is_optional()) {
        let Some(slot) = slot(field).filter(|slot| !settled.contains(slot)) else {
            continue;
        };
        let term = |name: &str| query.terms.get(name).filter(|term| !term.is_blank());
        let key = match term(&slot) {
            Some(Term::Constant(_)) => continue,
            Some(term) => match term.name() {
                Some(name) if bound(name) => continue,
                name => (true, name.unwrap_or(&slot).to_string()),
            },
            None => {
                *unasked.entry(slot.clone()).or_default() += 1;
                if term(name).is_none() {
                    continue;
                }
                (false, slot)
            }
        };
        reads.entry(key).or_default().push(field.the().to_string());
    }
    let refusals = reads.into_iter().filter_map(|((_, name), mut reads)| {
        reads.sort();
        let mut reads = reads.into_iter();
        Some((reads.next()?, reads.next()?, name))
    });
    match refusals.min() {
        Some((first, second, name)) => Err(UnsettledError {
            names: vec![name],
            first,
            second,
        }),
        None => Ok(unasked.values().any(|reads| *reads > 1)),
    }
}

/// Refuses the first by its words of the concepts `premises` read that are
/// refused [`alone`]: one whose layer the rule does not name, or one under an
/// `unless` whose layer no other premise names.
fn each_alone(premises: &[Premise], types: &TypeEnv) -> Result<(), UnsettledError> {
    let named: BTreeSet<String> = premises
        .iter()
        .filter(|premise| matches!(premise, Premise::Assert(_)))
        .flat_map(|premise| {
            Needs::of(premise)
                .names()
                .map(String::from)
                .collect::<Vec<_>>()
        })
        .collect();
    let refused = |premise: &Premise| match premise {
        Premise::Assert(Proposition::Concept(query)) => alone(query, |_| true).err(),
        Premise::Unless(Negation(Proposition::Concept(query))) => {
            alone(query, |name| named.contains(name)).err()
        }
        _ => None,
    };
    let refusals = premises.iter().filter(|premise| refused(premise).is_some());
    let refusals = refusals.filter_map(|premise| refused(&apply_types(premise.clone(), types)));
    let words = |it: &UnsettledError| (it.first.clone(), it.second.clone(), it.names.clone());
    refusals.min_by_key(words).map_or(Ok(()), Err)
}

/// Refuses `premises`, lowered and typed by `types`, where an answer goes by
/// which of two optional reads runs first.
///
/// It takes the premises as the planner does, each once it can run, and an
/// optional read last where another premise names what it asks for. Where only
/// such reads are left, one is refused beside another whose run would bind
/// what it asks for.
pub(crate) fn check(premises: &[Premise], types: &TypeEnv) -> Result<(), TypeError> {
    each_alone(premises, types)?;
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
    /// Which do not run by themselves.
    barred: Vec<bool>,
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
            barred: vec![false; left.len()],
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

    /// What the read at `at`, which can run, has in common with those alike.
    fn alike(&mut self, at: usize) -> Alike<'a> {
        let left = self.left;
        let binds = self.binds(at).unwrap_or_default();
        let held = left[at].needs.held().collect::<BTreeSet<_>>().into_iter();
        let binds = held.filter(|name| binds.contains(name) && !self.bound.contains(name));
        let shared = |name: &&str| self.holding[name].iter().any(|it| *it != at);
        let asked = match left[at].asked.as_slice() {
            [one] => vec![(one.name, "")],
            asked => asked.iter().map(|it| (it.name, it.the.as_str())).collect(),
        };
        (binds.filter(shared).collect(), asked)
    }

    /// Runs each of `next` that can run and waits for no other, and all that
    /// can run after them.
    fn run(&mut self, mut next: Vec<usize>) -> Trail {
        let mut trail = Trail::default();
        while let Some(at) = next.pop() {
            if self.gone[at] || self.barred[at] || self.binds(at).is_none() {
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
    let mut found: Option<Words<'a>> = None;
    let mut alike: BTreeSet<Alike<'a>> = BTreeSet::new();
    let mut later: Later<'a> = HashMap::new();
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
        if !alike.insert(search.alike(one)) {
            continue;
        }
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
                let reads: Reads<'_> = reads.copied().collect();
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
                    let reads = reads.iter().map(|(at, _)| (*at, words.clone()));
                    later.entry(one).or_default().extend(reads);
                }
            }
        }
    }
    for reads in later.values_mut() {
        reads.sort_by(|a, b| a.1.cmp(&b.1));
    }
    let waiting: Vec<usize> = waiting.iter().copied().collect();
    for at in &waiting {
        search.barred[*at] = true;
    }
    without(search, &waiting, &later, &mut found);
    for at in &waiting {
        search.barred[*at] = false;
    }
    found.map(|(first, second, names)| UnsettledError {
        names: names.into_iter().map(String::from).collect(),
        first: first.to_string(),
        second: second.to_string(),
    })
}

/// What two reads that can run have in common where one of them says of the
/// rule what both do: the variables it binds that another premise holds, and
/// what it asks for, with the relations where it asks for several layers.
///
/// Of two alike, what follows from one follows from the other, and no read
/// waits for the one alone. So the one that reads the lesser relation is
/// refused in the lesser words.
type Alike<'a> = (Vec<&'a str>, Vec<(&'a str, &'a str)>);

/// The reads that cannot run yet and ask for what one that can would bind, in
/// the order of their refusals.
type Later<'a> = HashMap<usize, Vec<(usize, Words<'a>)>>;

/// Finds the first refusal of `later`, of a read that can run once all that
/// wait have but the one it is held against. `ones` are those left to hold it
/// against, and the others that wait have run.
///
/// Each half runs before the other half is asked about, so a premise is run
/// as often as the ones can be halved, and not once for each of them.
fn without<'a>(
    search: &mut Search<'a>,
    ones: &[usize],
    later: &Later<'a>,
    found: &mut Option<Words<'a>>,
) {
    if !ones.iter().any(|one| later.contains_key(one)) {
        return;
    }
    if let [one] = ones {
        let first = search.after(&[], Some(*one), |search, _| {
            let reads = later[one].iter();
            let mut reads = reads.take_while(|(_, words)| {
                let found = found.as_ref();
                found.is_none_or(|found| words < found)
            });
            reads.find(|(at, _)| {
                search.gone[*at]
                    || search.binds(*at).is_some()
                    // Nor does another wait for the read that is asked about.
                    || search.after(&[], Some(*at), |search, _| search.binds(*at).is_some())
            })
        });
        if let Some((_, words)) = first {
            *found = Some(words.clone());
        }
        return;
    }
    let (one, other) = ones.split_at(ones.len() / 2);
    for (ones, run) in [(one, other), (other, one)] {
        search.after(run, None, |search, _| without(search, ones, later, found));
    }
}

/// Reads, each by where its premise is, and what it asks for.
type Reads<'a> = Vec<(usize, &'a Asked<'a>)>;

/// The reads that ask for each variable, by the relation they read.
#[derive(Default)]
struct Asking<'a> {
    of: HashMap<&'a str, BTreeMap<&'a str, Reads<'a>>>,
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
        let mut said = Vec::new();
        while let Some(name) = next.pop() {
            if !search.bound.contains(name) {
                search.bound.add(name);
                said.push(name);
            }
            for at in search.holding.get(name).into_iter().flatten() {
                let it = &search.left[*at];
                search.steps += 1;
                if search.gone[*at] || !it.equates() || it.needs.feasible(&search.bound).is_err() {
                    continue;
                }
                each &= it
                    .needs
                    .held()
                    .all(|name| it.needs.names().any(|it| it == name));
                let binds = it.needs.held().filter(|name| !search.bound.contains(name));
                next.extend(binds.filter(|name| tied.insert(name)));
            }
        }
        for name in said {
            search.bound.remove(name);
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
