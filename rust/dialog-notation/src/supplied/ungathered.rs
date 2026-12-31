//! The rule a stored record says, with what each gather in it collects
//! written where an author writes it.
//!
//! A rule is stored as one record, in which a gather says its own conditions,
//! what it is of and its order ([`dialog_query::definition::Collected`]):
//!
//! ```clj
//! (deduce {:when   #{(?0 :list/name ?1)
//!                    ({:of ?2 :per [?0] :order [?2] :when #{(?0 :list/item ?2)}} list ?3)}
//!          :assert #{(?0 :app/page {:name ?1 :items [... ?3]})}})
//! ```
//!
//! An author writes one list of conditions, and says in the value what is
//! gathered of them, which is what this gives:
//!
//! ```clj
//! (deduce {:when   #{(?0 :list/name ?1) (?0 :list/item ?2)}
//!          :assert #{(?0 :app/page {:name ?1 :items [... (distinct ?2)]})}})
//! ```
//!
//! Which condition is whose is said by neither: the compile works it out of the
//! variables, as it did for the author. A record can say one no text comes to,
//! as a peer may write anything, so whoever shows the form compiles it and
//! compares the two.

use std::collections::{BTreeMap, BTreeSet};

use dialog_corpus::Value;

use crate::pattern::{replaced, rest, rest_of};
use crate::phase::compile::FOLDS;
use crate::phase::{apply, keyword, member, members, option, set, wrapped, written_type};
use crate::primitive::{LIST, QUOTE};
use crate::syntax::{Parameters, Syntax, tagged};
use crate::view::shape::spread::listing;

use super::stored::bare_word;

/// The word of a gather that gives the one row there is.
const FIRST: &str = "first";

/// The words of a gather that a condition says too.
const COUNTED: [&str; 2] = ["count", "distinct"];

/// A gather, with the gathers its conditions hold.
#[derive(Clone)]
struct Gather {
    word: String,
    is: Syntax,
    of: Vec<String>,
    by: Vec<String>,
    once: Vec<String>,
    /// Its conditions that gather nothing.
    when: Vec<Syntax>,
    within: Vec<Gather>,
    gives: String,
}

impl Gather {
    /// What its rows stand in the order of where that is written, `?at` of
    /// `... {?at ROW}`. `None` where they stand in the order of what they show,
    /// `... (distinct ROW)`.
    ///
    /// Both are stored as what the rows go by, and [`told`](crate::view::shape)
    /// says what that is: of a set, only what its rows show, entities first and
    /// then as the row shows it.
    fn key(&self) -> Option<&String> {
        let first = self.by.first()?;
        if self.word != LIST {
            return None;
        }
        let mut shown = Vec::new();
        self.is.variables(&mut shown);
        if self.when.iter().any(|form| at_key(form, first)) {
            return Some(first).filter(|_| {
                !matches!(shown.as_slice(), [only] if only == first) || self.by.len() > 1
            });
        }
        let place = |name: &String| {
            let place = shown.iter().position(|shown| shown == name)?;
            Some((!self.is_entity(name), place))
        };
        let places: Option<Vec<_>> = self.by.iter().map(place).collect();
        let as_shown = places.is_some_and(|places| places.is_sorted());
        Some(first).filter(|_| !as_shown)
    }

    /// What orders its rows where they are the pairs of a list a rule names,
    /// `(?xs = (list {:of ROW :order [?at ?name]}))`. `None` where a spread
    /// says the same.
    ///
    /// Such a list goes by its order and by what it shows. A spread goes by its
    /// order and by the entities its rows are read of, or holds an item once
    /// however many keys it has.
    fn listed(&self) -> Option<&[String]> {
        let first = self.key()?;
        if !self.once.is_empty() {
            return None;
        }
        let shown = variables(&self.is);
        let hidden = |name: &String| ![&self.of, &self.by].iter().any(|held| held.contains(name));
        let keyed = self.when.iter().any(|form| at_key(form, first));
        let mut named = self.when.iter().flat_map(variables);
        if !(keyed && self.by.len() > 1)
            && !named.any(|name| hidden(&name) && self.is_entity(&name))
        {
            return None;
        }
        (1..=self.by.len())
            .map(|at| self.by.split_at(at))
            .find(|(_, rest)| rest.iter().all(|name| shown.contains(name)))
            .map(|(order, _)| order)
    }

    /// Whether a condition says that `name` is an entity.
    fn is_entity(&self, name: &str) -> bool {
        let named = |held: &Syntax| matches!(held, Syntax::Variable(held) if held == name);
        self.when.iter().any(|form| {
            part(form, "of").is_some_and(named)
                || value_of(form).is_some_and(|held| wrapped(held, "entity").is_some_and(named))
        })
    }
}

/// What the form is for.
#[derive(Clone, Copy, PartialEq)]
enum To {
    /// To be read by a person: a count among the conditions is said of the fact
    /// it counts, `(?b :board/score* (count ?n))`.
    Show,
    /// To be compiled as it is: such a count is read of the rule that folds it,
    /// which the form holds, as the notation compiles one.
    Compile,
}

/// `form`, a definition as it is stored, as an author writes it. `None` where
/// it holds no gather.
pub(crate) fn ungathered(form: &Syntax) -> Option<Syntax> {
    written(form, To::Show)
}

/// `form`, a definition as it is stored, as what a view is compiled of. `None`
/// where it holds no gather.
pub(crate) fn compiled(form: &Syntax) -> Option<Syntax> {
    written(form, To::Compile)
}

fn written(form: &Syntax, to: To) -> Option<Syntax> {
    let Syntax::Application(kind, operand) = form else {
        return None;
    };
    let [Syntax::Map(parts)] = operand.items.as_slice() else {
        return None;
    };
    let part = |name: &str| parts.iter().find(|(key, _)| member(key) == Some(name));
    let (when, gathers) = split(members(&part("when")?.1)?);
    if gathers.is_empty() {
        return None;
    }
    let mut writing = Writing::of(when, gathers, parts, to);
    let mut written: Vec<(Syntax, Syntax)> = parts
        .iter()
        .filter(|(key, _)| member(key) != Some("when"))
        .map(|(key, held)| (key.clone(), writing.put(held)))
        .collect();
    let (mut when, folds) = writing.when();
    let writes = |(key, _): &&mut (Syntax, Syntax)| matches!(member(key), Some("assert"));
    if let Some((_, facts)) = written.iter_mut().find(|part| writes(part)) {
        of_any(&mut when, facts);
    }
    let mut all = vec![(keyword("when"), set(when))];
    all.extend(written);
    if !folds.is_empty() {
        all.push((keyword(FOLDS), Syntax::Tuple(folds)));
    }
    Some(Syntax::Application(
        kind.clone(),
        Parameters {
            items: vec![Syntax::Map(all)],
            terms: Default::default(),
        },
    ))
}

/// What a rule concludes of nothing in particular, `(_ :app/all ?x)`, is of an
/// entity the relation gives, `({:relation :app/all} entity-from ?of)`. An
/// author writes the blank.
fn of_any(when: &mut Vec<Syntax>, facts: &mut Syntax) {
    let Syntax::Map(facts) = facts else {
        return;
    };
    let [(_, fact)] = facts.as_mut_slice() else {
        return;
    };
    let (Some(Syntax::Variable(of)), Some(the)) = (part(fact, "of"), part(fact, "the")) else {
        return;
    };
    let (of, the) = (of.clone(), the.clone());
    let gives = |form: &Syntax| {
        let Syntax::Application(input, operand) = form else {
            return false;
        };
        let input = wrapped(input, QUOTE).unwrap_or(input);
        let from = matches!(operand.items.as_slice(),
            [Syntax::Reference(word), Syntax::Variable(output)]
                if word == "entity-from" && *output == of);
        let relation = match input {
            Syntax::Map(cells) => match cells.as_slice() {
                [(key, held)] => member(key) == Some("relation") && *held == the,
                _ => false,
            },
            Syntax::Constant(_) => true,
            _ => false,
        };
        from && relation
    };
    let named = |form: &Syntax| variables(form).contains(&of);
    if let [at] = (0..when.len())
        .filter(|at| named(&when[*at]))
        .collect::<Vec<_>>()
        .as_slice()
        && gives(&when[*at])
    {
        when.remove(*at);
        replace(fact, "of", Syntax::Blank);
    }
}

/// Puts `held` under `name` in the fact `form`.
fn replace(form: &mut Syntax, name: &str, held: Syntax) {
    if let Syntax::Application(_, operand) = form
        && let Some(Syntax::Map(parts)) = operand.items.last_mut()
        && let Some((_, is)) = parts.iter_mut().find(|(key, _)| member(key) == Some(name))
    {
        *is = held;
    }
}

/// The conditions `when` that gather nothing, each once, and those that do.
fn split<'a>(when: impl IntoIterator<Item = &'a Syntax>) -> (Vec<Syntax>, Vec<Gather>) {
    let (mut plain, mut gathers) = (Vec::new(), Vec::new());
    for form in when {
        let form = bare_word(form);
        match read(&form) {
            Some(gather) => gathers.push(gather),
            None if plain.contains(&form) => {}
            None => plain.push(form),
        }
    }
    (plain, gathers)
}

fn variables(tree: &Syntax) -> BTreeSet<String> {
    let mut found = Vec::new();
    tree.variables(&mut found);
    found.into_iter().collect()
}

/// How often `tree` names the variable `name`.
fn times(tree: &Syntax, name: &str) -> usize {
    let mut found = Vec::new();
    tree.variables(&mut found);
    found.iter().filter(|found| *found == name).count()
}

/// `({:of … :per … :when …} WORD ?gives)`, its parts.
fn read(form: &Syntax) -> Option<Gather> {
    let Syntax::Application(body, operand) = form else {
        return None;
    };
    let (Syntax::Map(entries), [Syntax::Reference(word), Syntax::Variable(gives)]) =
        (&**body, operand.items.as_slice())
    else {
        return None;
    };
    if !["count", "distinct", LIST, FIRST].contains(&word.as_str()) {
        return None;
    }
    let part = |name: &str| {
        let mut entries = entries.iter();
        entries.find_map(|(key, held)| (member(key) == Some(name)).then_some(held))
    };
    let names = |name: &str| match part(name) {
        Some(Syntax::Tuple(names)) => names.iter().flat_map(variables).collect(),
        _ => Vec::new(),
    };
    let (when, within) = split(members(part("when")?)?);
    Some(Gather {
        word: word.clone(),
        is: part("of")?.clone(),
        of: names("per"),
        by: names("order"),
        once: names("once"),
        when,
        within,
        gives: gives.clone(),
    })
}

/// What a condition gives a variable that stands in a value.
#[derive(Clone)]
enum Given {
    /// What a gather collects, by its place among them.
    Gathered(usize),
    /// A value written out.
    Is(Syntax),
    /// The items of one list and those of another after them.
    Joined(Syntax, Syntax),
}

/// A rule being written.
struct Writing {
    when: Vec<Syntax>,
    gathers: Vec<Gather>,
    /// The rules that fold what the conditions read, [`To::Compile`].
    folds: Vec<Syntax>,
    given: BTreeMap<String, (Given, Option<Syntax>)>,
    /// Which of the gathers give the one row there is or none, by the value
    /// of a condition that may have none.
    optional: BTreeSet<usize>,
    /// The conditions said where the value is.
    said: Vec<Syntax>,
    /// The premises that name a list.
    named: Vec<Syntax>,
    to: To,
}

/// `(?v = VALUE)`, a variable that is a list or a record.
fn tied(form: &Syntax) -> Option<(String, Syntax)> {
    let Syntax::Application(left, operand) = form else {
        return None;
    };
    let [Syntax::Reference(word), right] = operand.items.as_slice() else {
        return None;
    };
    let built = |tree: &Syntax| {
        matches!(tree, Syntax::Tuple(_) | Syntax::Map(_)) && !crate::select::is_set(tree)
    };
    match (word.as_str(), &**left, right) {
        ("=", Syntax::Variable(name), value) | ("=", value, Syntax::Variable(name))
            if built(value) =>
        {
            Some((name.clone(), value.clone()))
        }
        _ => None,
    }
}

/// `({:first A :second B} collection-concatenate ?v)`.
fn joined(form: &Syntax) -> Option<(String, Syntax, Syntax)> {
    let Syntax::Application(input, operand) = form else {
        return None;
    };
    let (Syntax::Map(cells), [Syntax::Reference(word), Syntax::Variable(output)]) =
        (&**input, operand.items.as_slice())
    else {
        return None;
    };
    let cell = |name: &str| {
        let mut cells = cells.iter();
        cells.find_map(|(key, held)| (member(key) == Some(name)).then(|| held.clone()))
    };
    let whole = word == "collection-concatenate" && cells.len() == 2;
    whole.then_some(())?;
    Some((output.clone(), cell("first")?, cell("second")?))
}

/// Adds `gathers`, and those each holds, to `into`.
fn every(gathers: Vec<Gather>, into: &mut Vec<Gather>) {
    for mut gather in gathers {
        let within = std::mem::take(&mut gather.within);
        every(within.clone(), into);
        gather.within = within;
        into.push(gather);
    }
}

impl Writing {
    fn of(root: Vec<Syntax>, held: Vec<Gather>, parts: &[(Syntax, Syntax)], to: To) -> Self {
        let mut gathers = Vec::new();
        every(held, &mut gathers);
        let mut when = root;
        let add = |when: &mut Vec<Syntax>, form: &Syntax| {
            if !when.contains(form) {
                when.push(form.clone());
            }
        };
        let conditions = gathers.iter().flat_map(|gather| &gather.when);
        let all: Vec<Syntax> = when.iter().chain(conditions).cloned().collect();
        let mut given = BTreeMap::new();
        for form in &all {
            if let Some((name, value)) = tied(form) {
                given.insert(name, (Given::Is(value), Some(form.clone())));
            } else if let Some((name, first, second)) = joined(form) {
                given.insert(name, (Given::Joined(first, second), Some(form.clone())));
            }
        }
        // What a condition reads as well is no part of a value alone.
        let read: BTreeSet<String> = all
            .iter()
            .filter(|form| tied(form).is_none() && joined(form).is_none())
            .flat_map(variables)
            .collect();
        given.retain(|name, _| !read.contains(name));
        // Neither is a fold that is what the rule concludes, whole.
        let concluded: Vec<Syntax> = parts
            .iter()
            .filter(|(key, _)| matches!(member(key), Some("assert" | "retract")))
            .filter_map(|(_, held)| members(held))
            .flatten()
            .filter_map(|fact| value_of(fact).cloned())
            .collect();
        let mut folds = Vec::new();
        for (at, gather) in gathers.iter().enumerate() {
            let whole = Syntax::Variable(gather.gives.clone());
            // Nor is one that stands in several places.
            let held = concluded.iter().map(|value| times(value, &gather.gives));
            let premise = read.contains(&gather.gives)
                || concluded.contains(&whole)
                || held.sum::<usize>() > 1;
            let said = match (premise, to) {
                (false, _) => None,
                (true, To::Show) => folded(gather).map(|fold| vec![fold]),
                (true, To::Compile) => fold_of(gather, &all).map(|(rule, read)| {
                    folds.push(rule);
                    read
                }),
            };
            match said {
                Some(said) => said.iter().for_each(|form| add(&mut when, form)),
                None => {
                    gather.when.iter().for_each(|form| add(&mut when, form));
                    given.insert(gather.gives.clone(), (Given::Gathered(at), None));
                }
            }
        }
        let mut writing = Writing {
            when,
            gathers,
            folds,
            given,
            optional: BTreeSet::new(),
            said: Vec::new(),
            named: Vec::new(),
            to,
        };
        writing.optionals();
        writing
    }

    /// A part of a value that is there where a condition finds something,
    /// `(option [:small ?note])` beside `(?i :item/note (option ?note))`, is
    /// stored as a gather that needs the value the condition may not have. An
    /// author writes the one condition.
    fn optionals(&mut self) {
        let mut same: BTreeMap<String, Syntax> = BTreeMap::new();
        for (at, gather) in self.gathers.iter().enumerate() {
            if !gather.by.is_empty() || ![LIST, FIRST].contains(&gather.word.as_str()) {
                continue;
            }
            for needed in &gather.when {
                let Some(needs) = value_of(needed).map(plain) else {
                    continue;
                };
                let Syntax::Variable(name) = needs else {
                    continue;
                };
                let may_miss = self.when.iter().position(|form| {
                    let held = value_of(form).and_then(option);
                    held.is_some_and(|held| {
                        let mut as_needed = form.clone();
                        replace(
                            &mut as_needed,
                            "is",
                            value_of(needed).cloned().unwrap_or(Syntax::Blank),
                        );
                        as_needed == *needed
                            && matches!(plain(held), Syntax::Variable(_) | Syntax::Blank)
                    })
                });
                let Some(may_miss) = may_miss else {
                    continue;
                };
                let form = &mut self.when[may_miss];
                match value_of(form).and_then(option).map(plain) {
                    Some(held @ Syntax::Variable(_)) => {
                        same.insert(name.clone(), held.clone());
                    }
                    _ => {
                        let held = value_of(needed).cloned().unwrap_or(Syntax::Blank);
                        replace(form, "is", apply("option", vec![held]));
                    }
                }
                self.said.push(needed.clone());
                self.optional.insert(at);
            }
        }
        if same.is_empty() {
            return;
        }
        let said = std::mem::take(&mut self.said);
        self.when.retain(|form| !said.contains(form));
        for form in &mut self.when {
            *form = replaced(form, &same);
        }
        for gather in &mut self.gathers {
            gather.is = replaced(&gather.is, &same);
            for form in &mut gather.when {
                *form = replaced(form, &same);
            }
        }
        for (given, form) in self.given.values_mut() {
            match given {
                Given::Is(value) => *value = replaced(value, &same),
                Given::Joined(first, second) => {
                    *first = replaced(first, &same);
                    *second = replaced(second, &same);
                }
                Given::Gathered(_) => {}
            }
            if let Some(form) = form {
                *form = replaced(form, &same);
            }
        }
    }

    /// The conditions, but for those said in a value, and the rules of the
    /// folds they read.
    fn when(self) -> (Vec<Syntax>, Vec<Syntax>) {
        let Writing {
            when,
            folds,
            said,
            named,
            ..
        } = self;
        let when = when.into_iter().filter(|form| !said.contains(form));
        let when = when.chain(named);
        (when.collect(), folds)
    }

    fn take(&mut self, name: &str) -> Option<Given> {
        let (given, form) = self.given.get(name)?.clone();
        if let Some(form) = form {
            self.said.push(form);
        }
        Some(given)
    }

    /// The rows of the gather `at`, as a list holds them.
    fn spread(&mut self, at: usize) -> Syntax {
        let gather = &self.gathers[at];
        if self.optional.contains(&at) {
            let row = gather.is.clone();
            return apply("option", vec![self.put(&row)]);
        }
        let gives = Syntax::Variable(gather.gives.clone());
        if let Some(order) = gather.listed().map(<[String]>::to_vec) {
            let row = gather.is.clone();
            let row = self.put(&row);
            if self.to == To::Compile {
                return listing(row, order[0].clone(), &order);
            }
            let order: Vec<Syntax> = order.into_iter().map(Syntax::Variable).collect();
            let order = match <[Syntax; 1]>::try_from(order) {
                Ok([one]) => one,
                Err(several) => Syntax::Tuple(several),
            };
            let parts = vec![(keyword("of"), row), (keyword("order"), order)];
            let list = apply(LIST, vec![Syntax::Map(parts)]);
            let premise = infix(gives.clone(), "=", list);
            if !self.named.contains(&premise) {
                self.named.push(premise);
            }
            return rest(gives);
        }
        let key = gather.key().cloned();
        let row = gather.is.clone();
        let row = self.put(&row);
        rest(match key {
            Some(key) => Syntax::Map(vec![(Syntax::Variable(key), row)]),
            None => apply("distinct", vec![row]),
        })
    }

    /// What the variable `name` stands for in a list, item by item.
    fn items(&mut self, name: &str) -> Option<Vec<Syntax>> {
        match self.given.get(name)?.0.clone() {
            Given::Gathered(at) if self.gathers[at].word == LIST => Some(vec![self.spread(at)]),
            Given::Gathered(_) => None,
            Given::Is(Syntax::Tuple(items)) => {
                self.take(name);
                Some(items.iter().flat_map(|item| self.item(item)).collect())
            }
            Given::Is(_) => None,
            Given::Joined(first, second) => {
                self.take(name);
                let each = [first, second];
                Some(
                    each.iter()
                        .flat_map(|part| self.item(&rest(part.clone())))
                        .collect(),
                )
            }
        }
    }

    /// The items that `item` of a list is.
    fn item(&mut self, item: &Syntax) -> Vec<Syntax> {
        let held = match rest_of(item) {
            Some(Syntax::Variable(name)) => self.items(name),
            Some(Syntax::Tuple(items)) => {
                Some(items.iter().flat_map(|item| self.item(item)).collect())
            }
            _ => None,
        };
        held.unwrap_or_else(|| vec![self.put(item)])
    }

    /// `tree` with what each variable in it stands for in its place.
    fn put(&mut self, tree: &Syntax) -> Syntax {
        if let Some(Syntax::Variable(name)) = option(tree)
            && let Some((Given::Gathered(at), _)) = self.given.get(name)
            && self.gathers[*at].word == FIRST
        {
            let row = self.gathers[*at].is.clone();
            return apply("option", vec![self.put(&row)]);
        }
        match tree {
            Syntax::Variable(name) => match self.given.get(name).map(|(given, _)| given.clone()) {
                Some(Given::Is(value)) => {
                    self.take(name);
                    self.put(&value)
                }
                Some(Given::Gathered(at)) => {
                    let gather = &self.gathers[at];
                    let row = gather.is.clone();
                    match gather.word.as_str() {
                        LIST => match self.spread(at) {
                            // A list named in a premise is one already.
                            spread
                                if self.to == To::Show && self.gathers[at].listed().is_some() =>
                            {
                                rest_of(&spread).cloned().unwrap_or(spread)
                            }
                            spread => Syntax::Tuple(vec![spread]),
                        },
                        FIRST => apply("option", vec![self.put(&row)]),
                        word => apply(word, vec![row]),
                    }
                }
                Some(Given::Joined(..)) => Syntax::Tuple(self.items(name).unwrap_or_default()),
                None => tree.clone(),
            },
            Syntax::Tuple(items) => {
                Syntax::Tuple(items.iter().flat_map(|item| self.item(item)).collect())
            }
            Syntax::Map(entries) => Syntax::Map(
                entries
                    .iter()
                    .map(|(key, held)| (key.clone(), self.put(held)))
                    .collect(),
            ),
            Syntax::Application(operator, operand) => Syntax::Application(
                operator.clone(),
                Parameters {
                    items: operand.items.iter().map(|item| self.put(item)).collect(),
                    terms: operand
                        .terms
                        .iter()
                        .map(|(key, held)| (key.clone(), self.put(held)))
                        .collect(),
                },
            ),
            other => other.clone(),
        }
    }
}

/// The parts of a fact, `(LAYER PICK {:the … :of … :is …})`.
fn parts(form: &Syntax) -> Option<&Vec<(Syntax, Syntax)>> {
    match form.operand()?.items.as_slice() {
        [Syntax::Reference(_), Syntax::Map(parts)] => Some(parts),
        _ => None,
    }
}

fn part<'a>(form: &'a Syntax, name: &str) -> Option<&'a Syntax> {
    let mut parts = parts(form)?.iter();
    parts.find_map(|(key, held)| (member(key) == Some(name)).then_some(held))
}

fn value_of(form: &Syntax) -> Option<&Syntax> {
    part(form, "is")
}

/// Whether `form` reads an entry of a collection by the key `name`.
fn at_key(form: &Syntax, name: &str) -> bool {
    let Some(Syntax::Map(the)) = part(form, "the") else {
        return false;
    };
    the.iter().any(|(key, held)| {
        member(key) == Some("name") && matches!(held, Syntax::Variable(key) if key == name)
    })
}

/// `value` without the type written on it.
fn plain(value: &Syntax) -> &Syntax {
    written_type(value).map_or(value, |(_, value)| value)
}

/// A count or a set of the values of one fact, as the condition that reads it,
/// `(?b :board/score* (count ?n))`.
fn folded(gather: &Gather) -> Option<Syntax> {
    let ([condition], []) = (gather.when.as_slice(), gather.within.as_slice()) else {
        return None;
    };
    if !COUNTED.contains(&gather.word.as_str()) || *plain(value_of(condition)?) != gather.is {
        return None;
    }
    let mut fold = condition.clone();
    let gives = Syntax::Variable(gather.gives.clone());
    replace(&mut fold, "is", apply(&gather.word, vec![gives]));
    Some(fold)
}

/// The rule that folds what `gather` does, and the conditions that read it.
/// `all` are those of the whole rule.
fn fold_of(gather: &Gather, all: &[Syntax]) -> Option<(Syntax, Vec<Syntax>)> {
    let ([of], []) = (gather.of.as_slice(), gather.within.as_slice()) else {
        return None;
    };
    if !COUNTED.contains(&gather.word.as_str()) {
        return None;
    }
    let fact = |the: &str, is: Syntax| {
        Syntax::Application(
            Box::new(Syntax::Blank),
            Parameters {
                items: vec![
                    Syntax::Reference("claim-one".into()),
                    Syntax::Map(vec![
                        (keyword("the"), keyword(the)),
                        (keyword("of"), Syntax::Variable(of.clone())),
                        (keyword("is"), is),
                    ]),
                ],
                terms: Default::default(),
            },
        )
    };
    let rule = |the: &str| {
        let fold = apply(&gather.word, vec![gather.is.clone()]);
        let parts = vec![
            (keyword("when"), set(gather.when.clone())),
            (keyword("assert"), set(vec![fact(the, fold)])),
        ];
        apply("deduce", vec![Syntax::Map(parts)])
    };
    let framed = rule("dialog/fold").value().ok()?;
    let the = crate::phase::fold::named_by(&framed, &gather.word);
    let gives = Syntax::Variable(gather.gives.clone());
    let elsewhere = |form: &&Syntax| !gather.when.contains(form);
    let bound = all.iter().filter(elsewhere).flat_map(variables);
    let mut read = Vec::new();
    if bound.into_iter().any(|name| name == *of) {
        let made = |part: &str| Syntax::Variable(tagged(&gather.gives, part));
        read.push(fact(&the, apply("option", vec![made("held")])));
        let none = match gather.word.as_str() {
            "count" => Syntax::Constant(Value::UnsignedInt(0)),
            _ => {
                read.push(infix(made("none"), "=", set(Vec::new())));
                made("none")
            }
        };
        let cells = Syntax::Map(vec![
            (keyword("source"), made("held")),
            (keyword("fallback"), none),
        ]);
        read.push(infix(cells, "coalesce", gives));
    } else {
        read.push(fact(&the, gives));
    }
    Some((rule(&the), read))
}

/// `(left WORD right)`.
fn infix(left: Syntax, word: &str, right: Syntax) -> Syntax {
    Syntax::Application(
        Box::new(left),
        Parameters {
            items: vec![Syntax::Reference(word.into()), right],
            terms: Default::default(),
        },
    )
}
