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
use crate::phase::fold::{redomained_all, renamed_by_rule};
use crate::phase::view::events;
use crate::phase::{apply, keyword, member, members, option, set, wrapped, written_type};
use crate::primitive::{LIST, QUASIQUOTE, QUOTE};
use crate::syntax::{Parameters, Syntax, tagged};
use crate::view::shape::is_view;

use super::stored::{bare_word, outside_backtick, spelled_out};

/// The word of a gather that gives the one row there is.
const FIRST: &str = "first";

/// The words of a gather that gives one of what it finds.
const ELECTS: [&str; 2] = ["max", "min"];

/// The words of a gather that a condition says too.
const COUNTED: [&str; 4] = ["count", "distinct", "max", "min"];

/// A gather, with the gathers its conditions hold.
#[derive(Clone)]
struct Gather {
    word: String,
    is: Syntax,
    of: Vec<String>,
    by: Vec<String>,
    /// Its conditions that gather nothing.
    when: Vec<Syntax>,
    within: Vec<Gather>,
    gives: String,
    /// The variables its rows show, in the order they do, those of a part that
    /// may be missing where that stands.
    shows: Vec<String>,
}

impl Gather {
    /// What its rows stand in the order of where that is written, `?at` of
    /// `... (list ROW :by ?at)`. `None` where they stand in the order of what they show,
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
        let shown = &self.shows;
        if self.when.iter().any(|form| at_key(form, first)) {
            let itself = matches!(shown.as_slice(), [only] if only == first);
            return (!itself || self.by.len() > 1).then_some(first);
        }
        let place = |name: &String| {
            let place = shown.iter().position(|shown| shown == name)?;
            Some((!self.is_entity(name), place))
        };
        let places: Option<Vec<_>> = self.by.iter().map(place).collect();
        let as_shown = places.is_some_and(|places| places.is_sorted());
        (!as_shown).then_some(first)
    }

    /// What the greatest or the least of them is taken by after the word `by`,
    /// where that is not what is gathered.
    fn taken_by(&self, by: Syntax) -> Vec<Syntax> {
        match self.by.as_slice() {
            [name] if ELECTS.contains(&self.word.as_str()) => {
                vec![by, Syntax::Variable(name.clone())]
            }
            _ => Vec::new(),
        }
    }

    /// Whether its rows go by nothing but what they show, as those of a part
    /// that may be missing do: one, or one for each value of a field of many.
    fn of_shown(&self) -> bool {
        let shown = variables(&self.is);
        self.by.iter().all(|name| shown.contains(name))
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
    /// To be read by a person: a count among the conditions is named beside
    /// what it counts, `(?b :board/score* ?s) (?n = (count ?s))`.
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
/// where it is no page and holds no gather.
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
    let (when, mut gathers) = split(members(&part("when")?.1)?);
    let mut parts = parts.clone();
    let mut when = when;
    let mut handles = false;
    let mut beside = false;
    // A page that reads nothing is a condition, `(?v = {:html …})`.
    for form in &mut when {
        let mut commands = false;
        let bare = unquoted(form, &mut commands);
        if tied(&bare).is_some_and(|(_, value)| is_view(&value)) {
            beside = true;
            handles |= commands;
            *form = bare;
        }
    }
    let page = parts.iter().any(|(_, held)| {
        let mut facts = members(held).unwrap_or_default().into_iter();
        let plain = |value: &Syntax| is_view(wrapped(value, QUOTE).unwrap_or(value));
        facts.any(|fact| value_of(fact).is_some_and(plain))
    });
    if page {
        for (key, held) in &mut parts {
            if member(key) != Some("when") {
                *held = unquoted(held, &mut handles);
            }
        }
        rows_unquoted(&mut gathers, &mut handles);
    }
    // A page is compiled of its value where it is concluded, and of the events
    // of its template, whatever it holds.
    let compiles = to == To::Compile && (page || beside);
    if gathers.is_empty() && !handles && !compiles {
        return None;
    }
    let parts = &parts;
    let writes = form.applies() == Some("induce");
    let mut writing = Writing::of(when, gathers, parts, to, page || beside, writes);
    let mut written: Vec<(Syntax, Syntax)> = parts
        .iter()
        .filter(|(key, _)| member(key) != Some("when"))
        .map(|(key, held)| (key.clone(), writing.put(held)))
        .collect();
    let (mut when, mut folds) = writing.when();
    // The branch answers by a fold only under the name made from it.
    let named = renamed_by_rule(&mut folds).into_iter().collect();
    for form in &mut when {
        *form = redomained_all(std::mem::replace(form, Syntax::Blank), &named);
    }
    let writes = |(key, _): &&mut (Syntax, Syntax)| matches!(member(key), Some("assert"));
    if let Some((_, facts)) = written.iter_mut().find(|part| writes(part)) {
        of_any(&mut when, facts);
    }
    // A page compiles a command as the event of its template.
    if to == To::Compile {
        when.iter_mut().for_each(|form| *form = evented(form));
        written
            .iter_mut()
            .for_each(|(_, held)| *held = evented(held));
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

/// The markup `tree` with each command in it as an author writes it, without
/// the backtick of the form it is stored as, or the quote where it holds no
/// variable. `found` says whether it has one.
fn unquoted(tree: &Syntax, found: &mut bool) -> Syntax {
    match tree {
        // An element with no variable in it is stored as one value.
        Syntax::Application(..)
            if matches!(
                wrapped(tree, QUOTE),
                Some(Syntax::Tuple(_) | Syntax::Map(_))
            ) =>
        {
            match spelled_out(tree) {
                Syntax::Application(..) => tree.clone(),
                element => unquoted(&element, found),
            }
        }
        Syntax::Application(_, operand) if tree.applies() == Some(QUASIQUOTE) => {
            *found = true;
            operand.items.first().unwrap_or(tree).clone()
        }
        Syntax::Application(operator, operand) => {
            let mut operand = operand.clone();
            let held = operand.items.iter_mut().chain(operand.terms.values_mut());
            held.for_each(|held| *held = unquoted(held, found));
            Syntax::Application(operator.clone(), operand)
        }
        Syntax::Tuple(items) => {
            Syntax::Tuple(items.iter().map(|item| unquoted(item, found)).collect())
        }
        Syntax::Map(entries) => {
            let entries = entries.iter();
            let each = entries.map(|(key, held)| {
                let command = match member(key).is_some_and(|name| name.starts_with("on")) {
                    true => command(held, found),
                    false => held.clone(),
                };
                (key.clone(), unquoted(&command, found))
            });
            Syntax::Map(each.collect())
        }
        other => other.clone(),
    }
}

/// What a handler holds, the command it sends without a quote: `'(:todo/add!
/// {:title "a"})`, or the same under the `:assert` of its options.
fn command(held: &Syntax, found: &mut bool) -> Syntax {
    match held {
        Syntax::Application(..) if let Some(sent) = wrapped(held, QUOTE) => {
            *found = true;
            command(sent, found)
        }
        Syntax::Map(options) => {
            let each = options.iter().map(|(key, held)| {
                let held = match member(key) {
                    Some("assert") => command(held, found),
                    _ => held.clone(),
                };
                (key.clone(), held)
            });
            Syntax::Map(each.collect())
        }
        other => other.clone(),
    }
}

/// `tree` with the commands of each page in it, `{:html …}`, as the events a
/// page's template holds ([`events`]). One that is none stays, and the compile
/// says why.
fn evented(tree: &Syntax) -> Syntax {
    match tree {
        Syntax::Map(entries) if is_view(tree) => {
            let each = entries.iter().map(|(key, held)| {
                let held = events(held).unwrap_or_else(|_| held.clone());
                (key.clone(), held)
            });
            Syntax::Map(each.collect())
        }
        Syntax::Map(entries) => {
            let entries = entries.iter();
            Syntax::Map(
                entries
                    .map(|(key, held)| (key.clone(), evented(held)))
                    .collect(),
            )
        }
        Syntax::Application(operator, operand) => {
            let mut operand = operand.clone();
            let held = operand.items.iter_mut().chain(operand.terms.values_mut());
            held.for_each(|held| *held = evented(held));
            Syntax::Application(operator.clone(), operand)
        }
        other => other.clone(),
    }
}

/// `gathers` with the markup of their rows [`unquoted`].
fn rows_unquoted(gathers: &mut [Gather], found: &mut bool) {
    for gather in gathers {
        gather.is = unquoted(&gather.is, found);
        rows_unquoted(&mut gather.within, found);
    }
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
    let word = word.as_str();
    if !COUNTED.contains(&word) && ![LIST, FIRST].contains(&word) {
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
        word: word.to_string(),
        is: part("of")?.clone(),
        of: names("per"),
        by: names("order"),
        when,
        within,
        gives: gives.clone(),
        shows: Vec::new(),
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

/// `([A B] collection-concatenate ?v)`.
fn joined(form: &Syntax) -> Option<(String, Syntax, Syntax)> {
    let Syntax::Application(input, operand) = form else {
        return None;
    };
    let (Syntax::Tuple(parts), [Syntax::Reference(word), Syntax::Variable(output)]) =
        (&**input, operand.items.as_slice())
    else {
        return None;
    };
    match parts.as_slice() {
        [first, second] if word == "collection-concatenate" => {
            Some((output.clone(), first.clone(), second.clone()))
        }
        _ => None,
    }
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
    /// `page` says that it is a page, the one value that takes a part that may
    /// be missing, `(option [:li ?n])`: elsewhere the same is a list of one.
    /// `writes` says that the rule writes what it concludes.
    fn of(
        root: Vec<Syntax>,
        held: Vec<Gather>,
        parts: &[(Syntax, Syntax)],
        to: To,
        page: bool,
        writes: bool,
    ) -> Self {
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
        // A write is made once a match, so what a rule writes of a count is read
        // in a condition.
        let concluded: BTreeSet<String> = parts
            .iter()
            .filter(|(key, _)| matches!(member(key), Some("assert" | "retract")))
            .filter_map(|(_, held)| members(held))
            .flatten()
            .filter_map(value_of)
            .flat_map(variables)
            .collect();
        let mut folds = Vec::new();
        let premised = |gather: &Gather| {
            let written = writes && concluded.contains(&gather.gives);
            // In a head it would pick the whole record, `{:m (min ?a)}`.
            let elects = ELECTS.contains(&gather.word.as_str());
            read.contains(&gather.gives) || written || elects
        };
        // What the rule of a fold reads of another is part of that rule.
        let mut within = Vec::new();
        for gather in &gathers {
            if to == To::Compile && premised(gather) && fold_of(gather, &all).is_some() {
                every(gather.within.clone(), &mut within);
            }
        }
        let within: BTreeSet<String> = within.into_iter().map(|gather| gather.gives).collect();
        for (at, gather) in gathers.iter().enumerate() {
            if within.contains(&gather.gives) {
                continue;
            }
            let premise = premised(gather);
            let said = match (premise, to) {
                (false, _) => None,
                (true, To::Show) => folded(gather),
                (true, To::Compile) => fold_of(gather, &all).map(|(rules, read)| {
                    folds.extend(rules);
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
        };
        if page {
            writing.members();
            writing.optionals();
        }
        for at in 0..writing.gathers.len() {
            let mut shows = Vec::new();
            writing.shows(&writing.gathers[at].is, &mut shows);
            writing.gathers[at].shows = shows;
        }
        writing
    }

    /// Adds what `tree` shows to `into`, with what a part of it that may be
    /// missing does, and nothing of the rows it holds.
    fn shows(&self, tree: &Syntax, into: &mut Vec<String>) {
        match tree {
            Syntax::Variable(name) => match self.given.get(name) {
                Some((Given::Is(value), _)) => self.shows(value, into),
                Some((Given::Joined(first, second), _)) => {
                    self.shows(first, into);
                    self.shows(second, into);
                }
                Some((Given::Gathered(at), _))
                    if self.optional.contains(at) || self.gathers[*at].word == FIRST =>
                {
                    self.shows(&self.gathers[*at].is, into)
                }
                Some((Given::Gathered(at), _)) if self.gathers[*at].word == LIST => {}
                _ => into.push(name.clone()),
            },
            Syntax::Tuple(items) => items.iter().for_each(|item| self.shows(item, into)),
            Syntax::Map(entries) => {
                for (key, held) in entries {
                    self.shows(key, into);
                    self.shows(held, into);
                }
            }
            Syntax::Application(_, operand) => {
                let held = operand.items.iter().chain(operand.terms.values());
                held.for_each(|held| self.shows(held, into));
            }
            _ => {}
        }
    }

    /// A part of a value that is there where a member of a record is,
    /// `(option [:b ?note])` beside `(?l :list/cards* {:text ?t :note (option
    /// ?note)})`, is stored as a gather that reads the record again with the
    /// member there, and ties the two. An author writes the one condition.
    ///
    /// A part that needs several is told apart by all of them or none, which
    /// two records and a `collection-whole` say. An author writes nothing of it.
    fn members(&mut self) {
        let mut same: BTreeMap<String, Syntax> = BTreeMap::new();
        let mut said = Vec::new();
        for form in &self.when {
            if let Some((whole, all)) = whole_of(form)
                && let Some((one, held)) = tie_of(&self.when, &whole)
                && let Some((other, shown)) = tie_of(&self.when, &all)
            {
                let pairs = held.iter().zip(&shown);
                same.extend(pairs.map(|(held, shown)| {
                    let held = Syntax::Variable(held.clone());
                    (shown.clone(), held)
                }));
                said.extend([form.clone(), one, other]);
            }
        }
        let mut found = Vec::new();
        for (at, gather) in self.gathers.iter().enumerate() {
            if !gather.of_shown() || ![LIST, FIRST].contains(&gather.word.as_str()) {
                continue;
            }
            let shown = variables(&gather.is);
            for form in &gather.when {
                let Some((one, other)) = equal(form) else {
                    continue;
                };
                let (part, whole) = match shown.contains(&one) {
                    true => (one, other),
                    false => (other, one),
                };
                if shown.contains(&part) && self.when.iter().any(|form| misses(form, &whole)) {
                    found.push((at, whole.clone()));
                    same.insert(part, Syntax::Variable(whole));
                    said.push(form.clone());
                }
            }
            // Another value the part needs is a whole condition's.
            if !found.iter().any(|(tied, _)| *tied == at) {
                continue;
            }
            for needed in &gather.when {
                let Some(Syntax::Variable(part)) = value_of(needed).map(plain) else {
                    continue;
                };
                let whole = self.when.iter().find_map(|form| {
                    let Syntax::Variable(whole) = plain(value_of(form).and_then(option)?) else {
                        return None;
                    };
                    let as_part = BTreeMap::from([(whole.clone(), Syntax::Variable(part.clone()))]);
                    (replaced(&present(form, whole), &as_part) == *needed).then_some(whole)
                });
                if let Some(whole) = whole.filter(|_| shown.contains(part)) {
                    found.push((at, whole.clone()));
                    same.insert(part.clone(), Syntax::Variable(whole.clone()));
                }
            }
        }
        if same.is_empty() {
            return;
        }
        self.when.retain(|form| !said.contains(form));
        self.rename(&same);
        for (at, name) in found {
            self.optional.insert(at);
            let there = self.when.iter().filter(|form| misses(form, &name));
            let there: Vec<Syntax> = there.map(|form| present(form, &name)).collect();
            self.when.retain(|form| !there.contains(form));
        }
        let mut each = Vec::new();
        for form in std::mem::take(&mut self.when) {
            if !each.contains(&form) {
                each.push(form);
            }
        }
        self.when = each;
    }

    /// A part of a value that is there where a condition finds something,
    /// `(option [:small ?note])` beside `(?i :item/note (option ?note))`, is
    /// stored as a gather that needs the value the condition may not have. An
    /// author writes the one condition.
    fn optionals(&mut self) {
        let mut same: BTreeMap<String, Syntax> = BTreeMap::new();
        for (at, gather) in self.gathers.iter().enumerate() {
            if self.optional.contains(&at)
                || !gather.of_shown()
                || ![LIST, FIRST].contains(&gather.word.as_str())
            {
                continue;
            }
            for needed in &gather.when {
                let Some(needs) = value_of(needed).map(plain) else {
                    continue;
                };
                // A member of a record, which both read of the one record.
                if let Syntax::Map(_) = needs {
                    for form in &mut self.when {
                        let mut each = BTreeMap::new();
                        if let Some(whole) = with_member(form, needed, &mut each) {
                            *form = whole;
                            same.extend(each);
                            self.said.push(needed.clone());
                            self.optional.insert(at);
                            break;
                        }
                    }
                    continue;
                }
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
                    // Rows with an order of their own are no such part.
                    if !gather.by.is_empty() {
                        continue;
                    }
                    // Where the rows around it do not say so, the one condition
                    // of what it shows is what may give nothing.
                    let shows = variables(&gather.is);
                    let holds = |form: &Syntax| {
                        let name = value_of(form).map(plain);
                        matches!(name, Some(Syntax::Variable(name)) if shows.contains(name))
                    };
                    let mut others = gather.when.iter().filter(|form| holds(form));
                    if others.next() == Some(needed)
                        && others.next().is_none()
                        && let Some(form) = self.when.iter_mut().find(|form| *form == needed)
                        && let Some(value) = value_of(needed)
                    {
                        replace(form, "is", apply("option", vec![value.clone()]));
                        self.optional.insert(at);
                    }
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
        self.rename(&same);
    }

    /// Writes each variable of `same` as what it is there.
    fn rename(&mut self, same: &BTreeMap<String, Syntax>) {
        for form in &mut self.when {
            *form = replaced(form, same);
        }
        for gather in &mut self.gathers {
            gather.is = replaced(&gather.is, same);
            let names = [&mut gather.of, &mut gather.by];
            for name in names.into_iter().flatten() {
                if let Some(Syntax::Variable(is)) = same.get(name) {
                    name.clone_from(is);
                }
            }
            for form in &mut gather.when {
                *form = replaced(form, same);
            }
        }
        for (given, form) in self.given.values_mut() {
            match given {
                Given::Is(value) => *value = replaced(value, same),
                Given::Joined(first, second) => {
                    *first = replaced(first, same);
                    *second = replaced(second, same);
                }
                Given::Gathered(_) => {}
            }
            if let Some(form) = form {
                *form = replaced(form, same);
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

    /// The rows of the gather `at`, as a tuple that holds them spreads them.
    fn spread(&mut self, at: usize) -> Syntax {
        let gather = &self.gathers[at];
        if self.optional.contains(&at) {
            let row = gather.is.clone();
            return apply("option", vec![self.put(&row)]);
        }
        let key = gather.key().cloned();
        let row = gather.is.clone();
        let row = self.put(&row);
        rest(match key {
            Some(key) => apply(LIST, vec![row, keyword("by"), Syntax::Variable(key)]),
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

    /// Whether a variable in `tree` stands for something.
    fn stands_in(&self, tree: &Syntax) -> bool {
        let mut names = Vec::new();
        tree.variables(&mut names);
        names.iter().any(|name| self.given.contains_key(name))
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
        // A set is stored after a backtick, and a gather in it is none there.
        if let Some(set) = wrapped(tree, QUASIQUOTE).filter(|held| crate::select::is_set(held))
            && self.stands_in(set)
        {
            return self.put(&outside_backtick(set));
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
                            rows if self.optional.contains(&at) => Syntax::Tuple(vec![rows]),
                            rows => match rest_of(&rows) {
                                Some(list) if list.applies() == Some(LIST) => list.clone(),
                                _ => Syntax::Tuple(vec![rows]),
                            },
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

/// `(?a = ?b)`.
fn equal(form: &Syntax) -> Option<(String, String)> {
    let Syntax::Application(left, operand) = form else {
        return None;
    };
    match (&**left, operand.items.as_slice()) {
        (Syntax::Variable(one), [Syntax::Reference(word), Syntax::Variable(other)])
            if word == "=" =>
        {
            Some((one.clone(), other.clone()))
        }
        _ => None,
    }
}

/// `({:record ?a :keys […]} collection-whole ?b)`.
fn whole_of(form: &Syntax) -> Option<(String, String)> {
    let Syntax::Application(input, operand) = form else {
        return None;
    };
    let (Syntax::Map(cells), [Syntax::Reference(word), Syntax::Variable(whole)]) =
        (&**input, operand.items.as_slice())
    else {
        return None;
    };
    let of = cells.iter().find(|(key, _)| member(key) == Some("record"));
    match of {
        Some((_, Syntax::Variable(of))) if word == "collection-whole" => {
            Some((of.clone(), whole.clone()))
        }
        _ => None,
    }
}

/// The condition of `when` that makes `name` a record of variables that may be
/// missing, and those.
fn tie_of(when: &[Syntax], name: &str) -> Option<(Syntax, Vec<String>)> {
    when.iter().find_map(|form| {
        let (_, Syntax::Map(cells)) = tied(form).filter(|(tied, _)| tied == name)? else {
            return None;
        };
        let held = cells
            .iter()
            .map(|(_, held)| match option(held).unwrap_or(held) {
                Syntax::Variable(held) => Some(held.clone()),
                _ => None,
            });
        Some((form.clone(), held.collect::<Option<_>>()?))
    })
}

/// Whether `tree` reads `name` where it may be missing.
fn misses(tree: &Syntax, name: &str) -> bool {
    present(tree, name) != *tree
}

/// `tree` with `name` there where it may be missing.
fn present(tree: &Syntax, name: &str) -> Syntax {
    if let Some(held) = option(tree)
        && matches!(plain(held), Syntax::Variable(held) if held == name)
    {
        return held.clone();
    }
    match tree {
        Syntax::Tuple(items) => {
            Syntax::Tuple(items.iter().map(|item| present(item, name)).collect())
        }
        Syntax::Map(entries) => {
            let entries = entries.iter();
            let each = entries.map(|(key, held)| (key.clone(), present(held, name)));
            Syntax::Map(each.collect())
        }
        Syntax::Application(operator, operand) => {
            let mut operand = operand.clone();
            let held = operand.items.iter_mut().chain(operand.terms.values_mut());
            held.for_each(|held| *held = present(held, name));
            Syntax::Application(operator.clone(), operand)
        }
        other => other.clone(),
    }
}

/// `whole`, a read of the one record that `needed` reads too, with each member
/// named that `needed` names. The names of `needed` for what `whole` names
/// already go into `same`. `None` where `needed` needs no member that `whole`
/// may miss, or where the two read anything else apart.
fn with_member(
    whole: &Syntax,
    needed: &Syntax,
    same: &mut BTreeMap<String, Syntax>,
) -> Option<Syntax> {
    let pick = whole.operand()?.items.first();
    if !matches!(pick, Some(Syntax::Reference(pick)) if pick == "claim-one") {
        return None;
    }
    let held = value_of(whole)?;
    let mut as_whole = needed.clone();
    replace(&mut as_whole, "is", held.clone());
    let mut needs = false;
    let named = named_member(held, value_of(needed)?, same, &mut needs)?;
    let mut all = whole.clone();
    replace(&mut all, "is", named);
    (needs && as_whole == *whole).then_some(all)
}

/// The value `whole` of [`with_member`]. `needs` says whether `needed` needs
/// what `whole` may miss.
fn named_member(
    whole: &Syntax,
    needed: &Syntax,
    same: &mut BTreeMap<String, Syntax>,
    needs: &mut bool,
) -> Option<Syntax> {
    if let (Syntax::Map(held), Syntax::Map(asked)) = (whole, needed) {
        let each = held.iter().map(|(key, held)| {
            let (_, asked) = asked.iter().find(|(name, _)| name == key)?;
            Some((key.clone(), named_member(held, asked, same, needs)?))
        });
        let each = each.collect::<Option<_>>()?;
        return (held.len() == asked.len()).then_some(Syntax::Map(each));
    }
    let held = option(whole).unwrap_or(whole);
    let asked = option(needed).unwrap_or(needed);
    *needs |= held != whole && asked == needed;
    match (plain(held), plain(asked)) {
        (Syntax::Blank, Syntax::Variable(_)) if held == whole => Some(asked.clone()),
        (Syntax::Blank, Syntax::Variable(_)) => Some(apply("option", vec![asked.clone()])),
        (Syntax::Variable(_), Syntax::Blank) => Some(whole.clone()),
        (is @ Syntax::Variable(held), Syntax::Variable(asked)) => {
            let other = held != asked;
            let before = other.then(|| same.insert(asked.clone(), is.clone()));
            let agrees = before.flatten().is_none_or(|before| before == *is);
            agrees.then(|| whole.clone())
        }
        (held, asked) => (held == asked).then(|| whole.clone()),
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

/// A count or a set that a condition reads, as an author names it: what it is
/// made of, and `(?n = (count ?t))`. What it reads of another, the greatest age
/// of those as old as that, is named so too, each by itself ([`every`]).
fn folded(gather: &Gather) -> Option<Vec<Syntax>> {
    let within = gather.within.iter().all(|one| folded(one).is_some());
    let names = matches!(gather.is, Syntax::Variable(_)) && within;
    if !names || !COUNTED.contains(&gather.word.as_str()) {
        return None;
    }
    let mut of = vec![gather.is.clone()];
    of.extend(gather.taken_by(keyword("by")));
    let made = apply(&gather.word, of);
    let mut said = gather.when.clone();
    said.push(infix(Syntax::Variable(gather.gives.clone()), "=", made));
    Some(said)
}

/// The rule that folds what `gather` does, after those of what it reads of
/// others, and the conditions that read it. `all` are those of the whole rule.
fn fold_of(gather: &Gather, all: &[Syntax]) -> Option<(Vec<Syntax>, Vec<Syntax>)> {
    let [of] = gather.of.as_slice() else {
        return None;
    };
    let mut rules = Vec::new();
    let mut when = gather.when.clone();
    for one in &gather.within {
        let (others, read) = fold_of(one, &gather.when)?;
        rules.extend(others);
        when.extend(read);
    }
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
        let mut of = vec![gather.is.clone()];
        of.extend(gather.taken_by(Syntax::Reference("by".into())));
        let fold = apply(&gather.word, of);
        let parts = vec![
            (keyword("when"), set(when.clone())),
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
    // There is no greatest and no least of nothing.
    let elects = ELECTS.contains(&gather.word.as_str());
    if !elects && bound.into_iter().any(|name| name == *of) {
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
            (keyword("value"), made("held")),
            (keyword("default"), none),
        ]);
        read.push(infix(cells, "coalesce", gives));
    } else {
        read.push(fact(&the, gives));
    }
    rules.push(rule(&the));
    Some((rules, read))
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
