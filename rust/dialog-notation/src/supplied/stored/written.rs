//! How the author of a stored rule wrote it: its source map
//! ([`SourceMap`]), and the form it gives back.
//!
//! A rule is stored in one spelling, whatever its author wrote, and no text is
//! kept. The map says what that spelling leaves out: what each variable was
//! called, one that is read nowhere too, and in which order the parts stood. It is worked out when the rule
//! is applied, by fitting the form that was written to the stored rule as a
//! search fits a pattern ([`super::fit`]), so it says of the stored rule only
//! what is found in it.
//!
//! A map is a word for how to show a rule and never for what the rule is. The
//! form it gives is shown where it saves as that very rule, and a map that
//! gives another, which a peer may write, is passed over.

use std::collections::BTreeMap;

use dialog_corpus::{Entity, Value};
use dialog_query::rule::source::{Name, SourceMap, Tie};

use super::fit::{Rule, aligned};
use super::{Claims, Types, spellings, stored_form, tidy};
use crate::analyze::Analyzer;
use crate::pattern::{bounded, replaced, rest_of};
use crate::phase::claim::is_open;
use crate::phase::expand::FORM_WORK;
use crate::phase::primitive::Definition;
use crate::phase::{apply, is_data, wrapped, written_type};
use crate::primitive::{LIST, QUOTE, TYPES};
use crate::rule::Taken;
use crate::supplied::ungathered::ungathered;
use crate::supplied::{asked, html, parts};
use crate::syntax::{Parameters, Syntax};

const RULE: &str = "rule";
const UNLESS: &str = "unless";

/// The forms of a document that came to rules, each with its place in it, and
/// what their names mean: what a map of each rule is worked out by once it is
/// stored.
#[derive(Clone, Debug)]
pub(crate) struct Sources {
    claims: Claims,
    forms: BTreeMap<Entity, (usize, Syntax)>,
}

impl Sources {
    pub(crate) fn new(analyzer: Analyzer, forms: BTreeMap<Entity, (usize, Syntax)>) -> Sources {
        Sources {
            claims: Claims::known(analyzer),
            forms,
        }
    }

    /// The forms as the text has them, where `taken` changed them.
    pub(crate) fn of_text(&mut self, taken: &Taken) {
        for (at, form) in self.forms.values_mut() {
            if let Some(text) = taken.text(*at) {
                *form = text.clone();
            }
        }
    }

    /// These, with each form where `origin` says it came of, and none that a
    /// rule about syntax made: its names are that rule's.
    pub(crate) fn of_made(&mut self, origin: &[(usize, bool)]) {
        self.forms.retain(|_, (at, _)| match origin.get(*at) {
            Some((from, as_written)) => {
                *at = *from;
                *as_written
            }
            None => false,
        });
    }

    /// The map of `rule`, whose body is `stored`, to the form it was written
    /// as.
    pub(crate) fn map(&self, rule: &Entity, stored: &Value) -> Option<SourceMap> {
        let (_, written) = self.forms.get(rule)?;
        let form = stored_form(rule, stored).ok()?;
        let stored = Definition::read(&ungathered(&form).unwrap_or(form)).ok()?;
        // A view is fitted as the rule it is.
        let written = html::rule(written).ok()?;
        let short = Some(shortened(&written)).filter(|short| *short != written);
        bounded(FORM_WORK, || {
            let map = self.claims.map(stored.clone(), &written);
            map.or_else(|| self.claims.map(stored, &short?))
        })
        .0
    }
}

impl Claims {
    fn map(&self, stored: Definition, written: &Syntax) -> Option<SourceMap> {
        let written = &sealed(written);
        let held = parts(&stored.form());
        let spelled = spellings(tidy(stored));
        let spelled: Vec<Rule> = (spelled.iter())
            .map(|shown| self.rule(shown, Types::Claimed))
            .collect();
        // The parts, and the variables whose `=` is closed among them.
        let readings: Vec<(Vec<Syntax>, Vec<String>)> = match asked::read(written) {
            Ok(readings) => (readings.into_iter())
                .filter_map(|asked| match asked.of {
                    asked::Of::Parts { parts, .. } => {
                        let tied = asked.tied.into_iter().map(|(name, _)| name);
                        Some((parts, tied.collect()))
                    }
                    _ => None,
                })
                .collect(),
            // One of them is written as no pattern is.
            Err(_) => {
                let said = said(written).concat();
                let kept = said
                    .iter()
                    .map(|part| asked::kept(&part.structured(), false));
                vec![(kept.collect(), Vec::new())]
            }
        };
        let ways = (readings.iter()).flat_map(|read| spelled.iter().map(move |to| (read, to)));
        for ((parts, tied), to) in ways {
            // A part left out would let the others stand where it does, and
            // give their names to the wrong variables.
            let Some((places, names)) = aligned(to, parts, self) else {
                continue;
            };
            let names = names.into_iter().map(|(shown, written)| {
                // `?0` is how `?~0` is shown.
                let stored = [format!("~{shown}"), shown];
                let stored = stored.into_iter().rev().find(|name| held.contains(name))?;
                Some(Name { stored, written })
            });
            // A commit refuses a map that names what the rule does not hold, and
            // the rule with it, which is worth more than how it was written.
            let map = SourceMap::named(names.collect::<Option<Vec<Name>>>()?).ok()?;
            let order = grouped(written, tied, places).filter(|order| !is_shown_order(order));
            let map = map.ordered(order.unwrap_or_default());
            let shown = self.as_written(to, &map);
            let blanks = shown.map(|shown| unread(&shown, &untied(written, tied)));
            let map = map.blank(blanks.unwrap_or_default());
            let shown = self.as_written(to, &map).filter(|_| !tied.is_empty());
            let ties = shown.map(|shown| ties(&shown, written, tied));
            let map = map.tied(ties.unwrap_or_default());
            return (!map.is_empty()).then_some(map);
        }
        None
    }

    /// `rule` as `map` says it was written.
    pub(super) fn as_written(&self, rule: &Rule, map: &SourceMap) -> Option<Syntax> {
        let named = |name: &str| map.written(&format!("~{name}")).or(map.written(name));
        let mut parts = Vec::new();
        let mut names = BTreeMap::new();
        for part in rule.parts() {
            let form = sealed(&part.form()?);
            for name in crate::supplied::parts(&form) {
                if let Some(written) = named(&name) {
                    names.insert(name, Syntax::Variable(written.to_string()));
                }
            }
            parts.push(form);
        }
        // Two variables under one name would be another rule.
        let mut distinct: Vec<String> = names.values().map(ToString::to_string).collect();
        distinct.sort();
        distinct.dedup();
        if distinct.len() < names.len() {
            return None;
        }
        let parts = parts.iter().map(|part| facing(replaced(part, &names)));
        let parts: Vec<Syntax> = parts.collect();
        let mut left = vec![true; parts.len()];
        let mut items = Vec::new();
        for places in map.order() {
            let mut each = Vec::new();
            for place in places {
                if !std::mem::take(left.get_mut(*place)?) {
                    return None;
                }
                each.push(parts[*place].clone());
            }
            items.extend(together(each));
        }
        let left = parts.into_iter().zip(left);
        items.extend(left.filter_map(|(part, left)| left.then_some(part)));
        let mut form = apply(RULE, items);
        let mut blanks = map.blanks().iter();
        name_blanks(&mut form, &mut blanks);
        Some(unsealed(&form))
    }
}

/// `tree` with each tuple that is a list and nothing else, `[... (list ?x :by
/// ?at)]`, as the list, `(list ?x :by ?at)`: the two say the same, and a stored
/// rule is shown as the second.
fn shortened(tree: &Syntax) -> Syntax {
    match tree {
        _ if is_data(tree) => tree.clone(),
        Syntax::Tuple(items) => match items.as_slice() {
            [item] if rest_of(item).and_then(Syntax::applies) == Some(LIST) => {
                rest_of(item).unwrap_or(item).clone()
            }
            _ => each_changed(tree, &shortened),
        },
        _ => each_changed(tree, &shortened),
    }
}

/// `tree` with each variable in a quote as the symbol it is, `?who` of
/// `'(call ?who)`: a name in a value is none of the rule's, whatever the rule
/// calls its own. [`unsealed`] takes it back.
pub(super) fn sealed(tree: &Syntax) -> Syntax {
    if wrapped(tree, QUOTE).is_some() {
        let mut names = Vec::new();
        tree.mentioned(&mut names);
        let symbol = |name: String| {
            let symbol = Syntax::Reference(format!("?{name}"));
            (name, symbol)
        };
        return replaced(tree, &names.into_iter().map(symbol).collect());
    }
    each_changed(tree, &sealed)
}

fn unsealed(tree: &Syntax) -> Syntax {
    match tree {
        Syntax::Reference(name) => match name.strip_prefix('?') {
            Some(name) => Syntax::Variable(name.to_string()),
            None => tree.clone(),
        },
        _ => each_changed(tree, &unsealed),
    }
}

/// `tree` with each tree in it, the key of an entry too, as `each` has it.
fn each_changed(tree: &Syntax, each: &dyn Fn(&Syntax) -> Syntax) -> Syntax {
    match asked::within(tree, each) {
        Syntax::Map(entries) => Syntax::Map(
            (entries.into_iter())
                .map(|(key, value)| (each(&key), value))
                .collect(),
        ),
        changed => changed,
    }
}

/// The facts each part of `written` says, each to be a part of the rule stored.
/// One written as no pattern is, `(assert (:mail/send! ?letter))` with no
/// subject, is a tree that no part is like.
fn said(written: &Syntax) -> Vec<Vec<Syntax>> {
    let items = written.operand().map_or(&[][..], |operand| &operand.items);
    let said = |item: &Syntax| match asked::part(item, true) {
        Ok(parts) => parts,
        Err(_) => vec![Syntax::Tuple(Vec::new())],
    };
    items.iter().map(said).collect()
}

/// `places`, where each fact `written` says stands, by the part that says it:
/// none for one that is stored as another. An `=` that is closed, of one of
/// `tied`, is no part.
fn grouped(written: &Syntax, tied: &[String], places: Vec<usize>) -> Option<Vec<Vec<usize>>> {
    let mut places = places.into_iter();
    let closed = closed(written, tied);
    let mut order = Vec::new();
    for (at, facts) in said(written).into_iter().enumerate() {
        if closed.iter().any(|(_, closed, _)| *closed == at) {
            continue;
        }
        order.push(places.by_ref().take(facts.len()).collect());
    }
    places.next().is_none().then_some(order)
}

/// The parts of `written` that tie a variable, one of `tied`, by an `=`: the
/// variable, which part it is, and what it is tied to.
fn closed(written: &Syntax, tied: &[String]) -> Vec<(String, usize, Syntax)> {
    let mut left = tied.to_vec();
    let items = written.operand().map_or(&[][..], |operand| &operand.items);
    let tie = |(at, item): (usize, &Syntax)| {
        let (one, other) = asked::equality(item)?;
        [(one, other), (other, one)]
            .into_iter()
            .find_map(|(side, value)| {
                let Syntax::Variable(name) = side else {
                    return None;
                };
                left.remove(left.iter().position(|left| left == name)?);
                Some((name.clone(), at, value.clone()))
            })
    };
    let mut closed: Vec<(String, usize, Syntax)> =
        items.iter().enumerate().filter_map(tie).collect();
    // One may name a part of what another does.
    let values = values(&closed);
    for _ in 1..closed.len() {
        for (_, _, value) in &mut closed {
            *value = replaced(value, &values);
        }
    }
    closed
}

fn values(closed: &[(String, usize, Syntax)]) -> BTreeMap<String, Syntax> {
    let value = |(name, _, value): &(String, usize, Syntax)| (name.clone(), value.clone());
    closed.iter().map(value).collect()
}

/// `written` without the parts that tie `tied`, and what each is tied to in the
/// place of the variable.
fn untied(written: &Syntax, tied: &[String]) -> Syntax {
    let closed = closed(written, tied);
    if closed.is_empty() {
        return written.clone();
    }
    let values = values(&closed);
    let items = written.operand().map_or(&[][..], |operand| &operand.items);
    let left = items.iter().enumerate();
    let left = left.filter(|(at, _)| !closed.iter().any(|(_, place, _)| place == at));
    apply(
        RULE,
        left.map(|(_, item)| replaced(item, &values)).collect(),
    )
}

/// Where what each of `tied` names in `written` stands in `shown`, which has it
/// in the place of the variable.
fn ties(shown: &Syntax, written: &Syntax, tied: &[String]) -> Vec<Tie> {
    let closed = closed(written, tied);
    let shown: Vec<String> = subtrees(shown).iter().map(|tree| said_as(tree)).collect();
    let tie = |(name, place, value): (String, usize, Syntax)| {
        let value = said_as(&value);
        let at = shown.iter().position(|tree| *tree == value)?;
        Some(Tie(name, at, place))
    };
    closed.into_iter().filter_map(tie).collect()
}

fn said_as(tree: &Syntax) -> String {
    tree.structured().to_string()
}

/// `form` and each tree inside it, each before those it holds. A type is passed
/// over: whether a form says one depends on the claims there are.
fn subtrees(form: &Syntax) -> Vec<&Syntax> {
    let mut all = Vec::new();
    let mut left = vec![form];
    while let Some(tree) = left.pop() {
        let inner = written_type(tree).map(|(_, inner)| inner);
        if let Some(inner) = inner.or_else(|| typed_constant(tree)) {
            left.push(inner);
            continue;
        }
        all.push(tree);
        let mut inner = Vec::new();
        each_in(tree, &mut |_, tree| inner.push(tree));
        left.extend(inner.into_iter().rev());
    }
    all
}

/// `1.5` of `(float 1.5)`.
fn typed_constant(tree: &Syntax) -> Option<&Syntax> {
    let Syntax::Application(operator, operand) = tree else {
        return None;
    };
    match (&**operator, operand.items.as_slice()) {
        (Syntax::Reference(word), [inner @ Syntax::Constant(_)])
            if operand.terms.is_empty() && TYPES.contains(&word.as_str()) =>
        {
            Some(inner)
        }
        _ => None,
    }
}

/// How many `=` a map may bring back: a pattern holds no more either.
const TIES: usize = 6;

/// `form` with the `=` that `ties` say it was written with, each before the
/// variable it names in what it was tied to. `None` where they say none, or
/// one of a part that `form` does not have.
pub(super) fn with_ties(form: &Syntax, ties: &[Tie]) -> Option<Syntax> {
    if ties.is_empty() || ties.len() > TIES {
        return None;
    }
    let trees = subtrees(form);
    let size = |tree: &Syntax| subtrees(tree).len();
    let mut found = Vec::new();
    for Tie(name, at, place) in ties {
        let value = (*trees.get(*at)?).clone();
        found.push((size(&value), name, *place, value));
    }
    // What holds another first.
    found.sort_by_key(|(size, ..)| std::cmp::Reverse(*size));
    let mut items = form.operand()?.items.clone();
    let mut parts: Vec<(usize, Syntax, Syntax)> = Vec::new();
    for (_, name, place, value) in found {
        let named = Syntax::Variable(name.clone());
        let held = (parts.iter_mut()).map(|(_, _, value)| value);
        for tree in items.iter_mut().chain(held) {
            *tree = swapped(tree, &value, &named);
        }
        parts.push((place, named, value));
    }
    parts.sort_by_key(|(place, ..)| *place);
    for (place, named, value) in parts {
        let part = crate::phase::apply_parts(named, "=", value);
        items.insert(place.min(items.len()), part);
    }
    Some(apply(RULE, items))
}

/// `tree` with `to` in each place `from` stands.
fn swapped(tree: &Syntax, from: &Syntax, to: &Syntax) -> Syntax {
    if tree == from {
        return to.clone();
    }
    asked::within(tree, &|inner| swapped(inner, from, to))
}

/// `(?key = [?t ?at])` for `([?t ?at] = ?key)`, as one writes it.
fn facing(part: Syntax) -> Syntax {
    match asked::equality(&part) {
        Some((one, other @ Syntax::Variable(_))) if !matches!(one, Syntax::Variable(_)) => {
            crate::phase::apply_parts(other.clone(), "=", one.clone())
        }
        _ => part,
    }
}

/// Whether `order` is the one the parts are shown in anyway.
fn is_shown_order(order: &[Vec<usize>]) -> bool {
    (order.iter().enumerate()).all(|(at, places)| *places == [at])
}

/// What each `_` of `shown` was called in `written`, in the order they stand:
/// a variable that is read nowhere is stored as none. The empty name where a
/// `_` was written, and none after the last that was called something.
fn unread(shown: &Syntax, written: &Syntax) -> Vec<String> {
    fn walk(shown: &Syntax, written: Option<&Syntax>, found: &mut Vec<String>) {
        // A type that the author left to the concept, `(text _)`.
        if let Some((kind, inner)) = written_type(shown)
            && written.is_some_and(|written| {
                written_type(written).is_none_or(|(written, _)| written != kind)
            })
        {
            return walk(inner, written, found);
        }
        if *shown == Syntax::Blank {
            found.push(match written {
                Some(Syntax::Variable(name)) => name.clone(),
                _ => String::new(),
            });
            return;
        }
        each_in(shown, &mut |at, inner| {
            walk(
                inner,
                written.and_then(|written| part_at(written, at)),
                found,
            );
        });
    }
    let mut found = Vec::new();
    walk(shown, Some(written), &mut found);
    let named = found.iter().rposition(|name| !name.is_empty());
    found.truncate(named.map_or(0, |at| at + 1));
    found
}

/// Gives each `_` of `form` in turn the name `blanks` has for it.
fn name_blanks<'a>(form: &mut Syntax, blanks: &mut impl Iterator<Item = &'a String>) {
    match form {
        Syntax::Blank => {
            if let Some(name) = blanks.next().filter(|name| !name.is_empty()) {
                *form = Syntax::Variable(name.clone());
            }
        }
        Syntax::Application(operator, operand) => {
            name_blanks(operator, blanks);
            for item in &mut operand.items {
                name_blanks(item, blanks);
            }
        }
        Syntax::Tuple(items) => items.iter_mut().for_each(|item| name_blanks(item, blanks)),
        Syntax::Map(entries) => {
            for (key, value) in entries {
                if !is_open(key, value) {
                    name_blanks(value, blanks);
                }
            }
        }
        _ => {}
    }
}

/// Where a tree stands in the one around it.
#[derive(Clone, Copy)]
enum At<'a> {
    Operator,
    Item(usize),
    Key(&'a Syntax),
}

/// `each` of the trees right inside `form`, in the order [`name_blanks`] takes
/// them. The `... _` of a record is none: one is open, said or not.
fn each_in<'a>(form: &'a Syntax, each: &mut dyn FnMut(At<'a>, &'a Syntax)) {
    match form {
        Syntax::Application(operator, operand) => {
            each(At::Operator, operator);
            let items = operand.items.iter().enumerate();
            items.for_each(|(at, item)| each(At::Item(at), item));
        }
        Syntax::Tuple(items) => {
            (items.iter().enumerate()).for_each(|(at, item)| each(At::Item(at), item));
        }
        Syntax::Map(entries) => (entries.iter())
            .filter(|(key, value)| !is_open(key, value))
            .for_each(|(key, value)| each(At::Key(key), value)),
        _ => {}
    }
}

/// The tree that stands `at` in `form`.
fn part_at<'a>(form: &'a Syntax, at: At) -> Option<&'a Syntax> {
    let mut found = None;
    each_in(form, &mut |other, inner| {
        let same = match (at, other) {
            (At::Operator, At::Operator) => true,
            (At::Item(at), At::Item(other)) => at == other,
            (At::Key(at), At::Key(other)) => at == other,
            _ => false,
        };
        if same {
            found = Some(inner);
        }
    });
    found
}

/// `facts` as one of several relations, `(?t :todo/title ?x :todo/done true)`,
/// where they are of one subject, said alike; each by itself otherwise.
fn together(facts: Vec<Syntax>) -> Vec<Syntax> {
    let one = || {
        let mut facts = facts.iter();
        let mut one = facts.next()?.clone();
        for fact in facts {
            one = joined(&one, fact)?;
        }
        Some(one)
    };
    one().map_or(facts, |one| vec![one])
}

fn joined(one: &Syntax, other: &Syntax) -> Option<Syntax> {
    let (Syntax::Application(of, first), Syntax::Application(also, second)) = (one, other) else {
        return None;
    };
    if of != also {
        return None;
    }
    let items = match (first.items.as_slice(), second.items.as_slice()) {
        // Each of two that must not hold stands in an `unless` of its own.
        _ if matches!(&**of, Syntax::Reference(word) if word == UNLESS) => return None,
        // `(assert FACT)` of each.
        ([first], [second]) => vec![joined(first, second)?],
        (first, [_, _]) if first.len() % 2 == 0 && !says_layer(first) => {
            first.iter().chain(&second.items).cloned().collect()
        }
        _ => return None,
    };
    Some(Syntax::Application(
        of.clone(),
        Parameters {
            items,
            terms: BTreeMap::new(),
        },
    ))
}

/// Whether the last pair of `items` is the layer of a fact, `:in :session`.
fn says_layer(items: &[Syntax]) -> bool {
    items.len() > 2 && items[items.len() - 2].as_label() == Some("in")
}
