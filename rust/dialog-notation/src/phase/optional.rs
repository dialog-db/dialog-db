//! What reads a relation whose value may be missing.
//!
//! A premise reads such a relation by `(option ?x)`, and gives its subject a
//! row either way, with the value or with none:
//!
//! ```clj
//! (concept :app/nick :the demo.app/nick :as (option text))
//! (query (deduce (?p :my/card {:name ?name :nick (option ?nick)}))
//!   (?p :app/name ?name)
//!   (?p :app/nick (option ?nick)))
//! ```
//!
//! A member of a record that its claim types `(option …)` is read so too,
//! `(?p :app/card {:name ?name :nick (option ?nick)})`.
//!
//! A plain `?nick` there would skip whoever has none and not say so, so it is
//! refused, naming what to write. So that every place that may give nothing
//! says so, no claim is needed for the mark: `(option ?x)` reads a relation
//! claimed without it the same way. What says which value it asks for,
//! `"Ada"`, or asks for some value whatever it is, `_`, binds nothing that may
//! be missing, and is no such read; nor is a premise under `unless`, which
//! binds nothing at all.
//!
//! What a rule or an assertion writes says so too, and only of what a claim
//! says may be missing: `(option ?x)` under a relation, or under a member of
//! a record, that is claimed without it is refused ([`unfit`]).
//!
//! A variable that only `(option ?x)` reads may hold nothing, so a record that
//! holds it says so as well, `{:name ?name :nick (option ?nick)}`: in what a
//! rule concludes, asserts, retracts or sends ([`unmarked_written`]), and in
//! one an equality builds. A plain `?nick` there is refused: it would leave
//! the member out, or send no command at all where the command needs it, and
//! not say so. One that another premise reads plainly is there in every row,
//! and stands plain.
//!
//! A list says it of its last part alone, `[?name (option ?nick)]`, and ends
//! before it where there is none. Without a part before that, what stands
//! behind it would stand in its place, so a mark there is refused, in what a
//! rule reads too, and a record is advised.
//!
//! Since the premise gives every subject a row, it says nothing of which
//! subjects there are: another premise has to.

use std::collections::{BTreeMap, BTreeSet};

use super::claim::{Claim, Field, Relations, Type};
use super::core::{Core, Kind};
use super::view::Bound;
use super::{fact_parts, formula_parts, is_data, member, option, wrapped, written_type};
use crate::Error;
use crate::pattern::collected::CollectedError;
use crate::pattern::rest_of;
use crate::primitive::listed;
use crate::syntax::{Syntax, unwritten};
use crate::view::shape::spread::{Gather, is_rows, said};

/// The refusal of each of `premises`, all that must hold together, that
/// reads what may be missing as if it never were, with its place among them.
pub(crate) fn unsaid(premises: &[&Syntax], relations: &Relations) -> Vec<(usize, Error)> {
    let each = premises.iter().enumerate();
    let mut unsaid: Vec<(usize, Error)> = each
        .flat_map(|(at, premise)| {
            let refused = unmarked(premise, relations).into_iter();
            refused.map(move |error| (at, error))
        })
        .collect();
    unsaid.extend(unmarked_equal(premises, relations));
    for (at, premise) in premises.iter().enumerate() {
        let inside = misplaced(premise).into_iter().chain(unaligned(premise));
        let inside = inside.chain(typed_items(premise));
        unsaid.extend(inside.map(|error| (at, error)));
    }
    unsaid
}

/// The refusal of each `... PATTERN` in `read` that marks a variable
/// `(option …)`: a variable of it holds what it took of every item side by
/// side, and an item without the part would give nothing to stand there. The
/// item itself is always there, so `[... (option ?x)]` is `[... ?x]`.
fn unaligned(read: &Syntax) -> Vec<Error> {
    if is_data(read) || is_rows(read) {
        return Vec::new();
    }
    let each = rest_of(read).map(|each| option(each).unwrap_or(each));
    if let Some(each) = each
        && let Some(name) = marked_within(each)
    {
        return vec![Error::Collected(CollectedError::MemberMissing {
            name: name.into(),
            part: read.to_string().into(),
            each: each.to_string().into(),
        })];
    }
    match read {
        Syntax::Tuple(items) => items.iter().flat_map(unaligned).collect(),
        Syntax::Map(entries) => entries
            .iter()
            .filter(|(key, _)| member(key) != Some(PAGE))
            .flat_map(|(_, value)| unaligned(value))
            .collect(),
        Syntax::Application(_, operand) => {
            let parts = operand.items.iter().chain(operand.terms.values());
            parts.flat_map(unaligned).collect()
        }
        _ => Vec::new(),
    }
}

/// The refusal of each `... PATTERN` of a list or a set in `read` that says a
/// type, `[... {:a (text ?x)}]`. The engine matches an item without it, so the
/// list `[{:a 4}]` would be found too, and a rule stored with it would conclude
/// less once the type is asked. `(any ?x)` names no type, and is refused there
/// by another check. Under a backtick it is no type but a list of the form.
fn typed_items(read: &Syntax) -> Vec<Error> {
    let typed = |item: &Syntax| {
        let each = rest_of(item).filter(|_| !is_rows(item));
        match each.and_then(typed_within) {
            Some(typed) => vec![Error::Collected(CollectedError::MemberTyped {
                typed: typed.to_string().into(),
                part: item.to_string().into(),
                each: each.unwrap_or(item).to_string().into(),
            })],
            None => typed_items(item),
        }
    };
    match read {
        _ if is_data(read) => Vec::new(),
        Syntax::Tuple(items) => items.iter().flat_map(typed).collect(),
        // A set's members are the values of a map with no names.
        Syntax::Map(entries) => entries.iter().flat_map(|(_, value)| typed(value)).collect(),
        Syntax::Application(_, operand) => {
            let parts = operand.items.iter().chain(operand.terms.values());
            parts.flat_map(typed_items).collect()
        }
        _ => Vec::new(),
    }
}

/// The first part of `read` that says a type, `(text ?x)` or `(text _)`.
fn typed_within(read: &Syntax) -> Option<&Syntax> {
    if let Some((word, _)) = written_type(read) {
        return (word != "any").then_some(read);
    }
    match read {
        _ if is_data(read) => None,
        Syntax::Tuple(items) => items.iter().find_map(typed_within),
        Syntax::Map(entries) => entries.iter().find_map(|(_, value)| typed_within(value)),
        Syntax::Application(_, operand) => {
            let mut parts = operand.items.iter().chain(operand.terms.values());
            parts.find_map(typed_within)
        }
        _ => None,
    }
}

/// The first variable `read` names under the mark, `(option ?note)`.
fn marked_within(read: &Syntax) -> Option<&str> {
    if let Some(held) = option(read) {
        return plain(held);
    }
    match read {
        _ if is_data(read) => None,
        Syntax::Tuple(items) => items.iter().find_map(marked_within),
        Syntax::Map(entries) => entries.iter().find_map(|(_, value)| marked_within(value)),
        Syntax::Application(_, operand) => {
            let mut parts = operand.items.iter().chain(operand.terms.values());
            parts.find_map(marked_within)
        }
        _ => None,
    }
}

/// The refusal of each equality of `premises` between a variable and a
/// record written out that says of a member that may be missing as if it
/// never were: where it builds the record, one that holds a variable that
/// may hold nothing, and where it takes one apart, one that what the record
/// is read as types `(option …)`.
fn unmarked_equal(premises: &[&Syntax], relations: &Relations) -> Vec<(usize, Error)> {
    let records: Vec<(usize, &str, &Syntax)> = premises
        .iter()
        .enumerate()
        .filter_map(|(at, premise)| {
            record_equal(premise).map(|(whole, record)| (at, whole, record))
        })
        .collect();
    if records.is_empty() {
        return Vec::new();
    }
    let given = given(premises);
    let written: Vec<Syntax> = premises.iter().map(|premise| (*premise).clone()).collect();
    let types = super::view::types_written(&written, relations);
    let missing = Missing {
        names: missing(premises),
        types: types.clone(),
    };
    let mut refused = Vec::new();
    for (at, whole, record) in records {
        let errors = match (builds(premises, &given, at), types.get(whole)) {
            (true, _) => omitted(premises[at], record, None, &missing),
            (false, Some(Bound::Typed(kind))) => unmarked_members(premises[at], record, kind),
            (false, _) => Vec::new(),
        };
        refused.extend(errors.into_iter().map(|error| (at, error)));
    }
    refused
}

/// The variable and the record or the list of `premise`, an equality of the
/// two, `(?card = {:name ?name})`, whichever is written first.
fn record_equal(premise: &Syntax) -> Option<(&str, &Syntax)> {
    match formula_parts(premise)? {
        (Syntax::Variable(whole), "=", record @ (Syntax::Map(_) | Syntax::Tuple(_)))
        | (record @ (Syntax::Map(_) | Syntax::Tuple(_)), "=", Syntax::Variable(whole)) => {
            Some((whole, record))
        }
        _ => None,
    }
}

/// Whether the premise at `at`, an equality of a variable and a record or a
/// list, builds it: no premise gives the variable a value ([`given`]), and it
/// names each member, as a pattern with `...` does not.
fn builds(premises: &[&Syntax], given: &BTreeSet<String>, at: usize) -> bool {
    let Some((whole, built)) = record_equal(premises[at]) else {
        return false;
    };
    let rest = |(key, _): &(Syntax, Syntax)| matches!(key, Syntax::Reference(name) if name == crate::pattern::REST);
    let open = match built {
        Syntax::Map(entries) => entries.iter().any(rest),
        Syntax::Tuple(items) => items
            .iter()
            .filter_map(rest_of)
            .any(|rest| plain(rest).is_some() || *rest == Syntax::Blank),
        _ => false,
    };
    !open && !given.contains(whole)
}

/// `name` and each variable that `ties` make one value with it.
fn tied<'a>(name: &'a str, ties: &[(&'a str, &'a str)]) -> BTreeSet<&'a str> {
    let mut same = BTreeSet::from([name]);
    loop {
        let before = same.len();
        for (one, other) in ties {
            if same.contains(one) || same.contains(other) {
                same.extend([*one, *other]);
            }
        }
        if same.len() == before {
            return same;
        }
    }
}

/// The variables that `premises` give a value from elsewhere: what a fact
/// holds, what a formula makes, what is tied to one of these, and what is taken
/// out of one. A record or a list that an equality builds is given by none of these, nor
/// by a use of it, in another record or as what a formula is of.
pub(crate) fn given(premises: &[&Syntax]) -> BTreeSet<String> {
    let mut given = BTreeSet::new();
    let mut ties = Vec::new();
    let mut records: Vec<(&str, &Syntax)> = Vec::new();
    for premise in premises {
        let mut named = Vec::new();
        match formula_parts(premise) {
            _ if premise.applies() == Some("unless") => {}
            Some((Syntax::Variable(one), "=", Syntax::Variable(other))) => {
                ties.push((one.as_str(), other.as_str()));
            }
            Some((one, "=", other)) => match record_equal(premise) {
                Some((whole, record)) => records.push((whole, record)),
                None => {
                    one.variables(&mut named);
                    other.variables(&mut named);
                }
            },
            Some((_, "<" | ">" | "<=" | ">=" | "!=", _)) => {}
            Some((_, _, result)) => result.variables(&mut named),
            None if fact_parts(premise).is_some() => premise.variables(&mut named),
            None => {}
        }
        given.extend(named);
    }
    // Written as two records, a value is taken out of one of them.
    for (at, (whole, _)) in records.iter().enumerate() {
        let same = tied(whole, &ties);
        let mut others = records.iter().enumerate();
        if others.any(|(other, (named, _))| other != at && same.contains(named)) {
            given.insert(whole.to_string());
        }
    }
    loop {
        let mut more = Vec::new();
        for (one, other) in &ties {
            if given.contains(*one) || given.contains(*other) {
                more.extend([one.to_string(), other.to_string()]);
            }
        }
        for (whole, record) in &records {
            if given.contains(*whole) {
                record.variables(&mut more);
            }
        }
        let before = given.len();
        given.extend(more);
        if given.len() == before {
            return given;
        }
    }
}

/// The variables that may hold nothing where each of `premises` holds:
/// those that `(option ?x)` reads, and no other premise asks a value of.
/// The source of a `coalesce`, and a member of a record that is built, take
/// one that is missing, and an `unless` binds none.
pub(crate) fn missing(premises: &[&Syntax]) -> BTreeSet<String> {
    fn read(node: &Syntax, may: &mut Vec<String>, there: &mut Vec<String>) {
        if let Some(held) = option(node) {
            return held.variables(may);
        }
        match node {
            _ if is_data(node) => node.variables(there),
            Syntax::Map(entries) => entries.iter().for_each(|(key, value)| {
                key.variables(there);
                read(value, may, there);
            }),
            Syntax::Tuple(items) => items.iter().for_each(|item| read(item, may, there)),
            Syntax::Application(operator, operand) => {
                operator.variables(there);
                let parts = operand.items.iter().chain(operand.terms.values());
                parts.for_each(|part| read(part, may, there));
            }
            _ => node.variables(there),
        }
    }
    let given = given(premises);
    let (mut may, mut there) = (Vec::new(), Vec::new());
    for (at, premise) in premises.iter().enumerate() {
        if premise.applies() == Some("unless") {
            continue;
        }
        match formula_parts(premise) {
            Some((Syntax::Map(entries), "coalesce", result)) => {
                result.variables(&mut there);
                let others = entries
                    .iter()
                    .filter(|(key, _)| member(key) != Some("value"));
                others.for_each(|(_, value)| value.variables(&mut there));
            }
            _ if builds(premises, &given, at) => {}
            _ => read(premise, &mut may, &mut there),
        }
    }
    may.retain(|name| !there.contains(name));
    may.into_iter().collect()
}

/// The refusal of each fact that `core` concludes, writes, retracts or sends
/// whose record holds in a plain variable what may be missing, with its place
/// among those asserted, `true`, or retracted.
pub(crate) fn unmarked_written(core: &Core, relations: &Relations) -> Vec<(bool, usize, Error)> {
    let mut refused = Vec::new();
    for (asserts, facts) in [(true, &core.assert), (false, &core.retract)] {
        for (at, fact) in facts.iter().enumerate() {
            let inside = misplaced(&fact.form).into_iter();
            refused.extend(inside.map(|error| (asserts, at, error)));
        }
    }
    let premises: Vec<&Syntax> = core.when.iter().map(|member| &member.form).collect();
    let Some(missing) = Missing::of(&premises, relations) else {
        return refused;
    };
    for (asserts, facts) in [(true, &core.assert), (false, &core.retract)] {
        for (at, fact) in facts.iter().enumerate() {
            let Some((subject, relation, value)) = fact_parts(&fact.form) else {
                continue;
            };
            let Some(label) = relation.as_label() else {
                continue;
            };
            let subject = subject.unwrap_or(&Syntax::Blank);
            let claim = relations.fitting(label, subject, &value, !asserts).ok();
            let mut errors = omitted(
                &fact.form,
                &value,
                claim.map(|claim| claim.value()),
                &missing,
            );
            if let Some(name) = missing.held(&value) {
                errors.push(missing.refused(&fact.form, &value, name, None, |_| {
                    let deduces = core.kind == Kind::Deduce;
                    let takes = !asserts || claim.is_none_or(|claim| takes_none(claim, deduces));
                    let way = match (takes, deduces, asserts) {
                        (false, ..) => Way::Kept,
                        (true, true, _) => Way::Whole("concluded", marked(&value)),
                        (true, false, true) => Way::Whole("written", marked(&value)),
                        (true, false, false) => Way::Whole("retracted", marked(&value)),
                    };
                    (value.to_string(), way)
                }));
            }
            refused.extend(errors.into_iter().map(|error| (asserts, at, error)));
        }
    }
    refused
}

/// The refusal of each part of `head`, what a select says an answer is, that
/// marks what may be missing where it can't stand, or holds it in a plain
/// variable, as [`unmarked_written`] refuses it of what a rule concludes.
pub(crate) fn unmarked_head(
    head: &Syntax,
    premises: &[&Syntax],
    relations: &Relations,
) -> Vec<Error> {
    let mut refused = misplaced(head);
    if let Some(missing) = Missing::of(premises, relations) {
        refused.extend(omitted(head, head, None, &missing));
    }
    refused
}

/// Whether what `claim` says of a relation takes a fact that may be missing. A
/// relation of many values may have none, whatever its claim types them, and
/// one that no claim is written for says nothing of it to a rule that
/// `deduces` it.
fn takes_none(claim: &Claim, deduces: bool) -> bool {
    claim.optional() || claim.starred() || (deduces && claim.concept)
}

/// `value` with the mark on it, `(option VALUE)`, as it is written.
fn marked(value: &Syntax) -> String {
    super::apply("option", vec![value.clone()]).to_string()
}

/// The refusal of `form` for each member of a record and each part of a list in
/// `written`, the value it holds, that says in a plain variable what is one of
/// `missing`, also where the record or list is what a `distinct` or a pick is
/// of, or a row after the dots. `kind` is what the value is typed.
fn omitted(form: &Syntax, written: &Syntax, kind: Option<&Type>, missing: &Missing) -> Vec<Error> {
    let mut refused = Vec::new();
    match (Folded::of(written), written) {
        // The member a record is picked by is there in the one that is picked.
        (Some(folded), _) => {
            if let Some((name, row)) = missing.held(folded.of).zip(folded.row) {
                refused.push(missing.refused(form, folded.of, name, None, |_| {
                    let mut marked = row.clone();
                    if let Syntax::Application(_, operand) = &mut marked {
                        operand.items[0] = super::apply("option", vec![folded.of.clone()]);
                    }
                    (said(row), Way::Row(said(&marked)))
                }));
            }
            let ranked = folded.by.and_then(plain).filter(|_| folded.picks);
            refused.extend(omitted(form, folded.of, None, &missing.without(ranked)));
        }
        (None, Syntax::Map(entries)) => {
            let members = match kind {
                Some(Type::Record(members)) => members.as_slice(),
                _ => &[],
            };
            for (key, value) in entries {
                let Some(key) = member(key) else { continue };
                // What a page shows of a missing value is its own to say.
                if key == PAGE {
                    continue;
                }
                let field = members.iter().find(|(named, _)| named == key);
                let field = field.map(|(_, field)| field);
                let Some(name) = missing.held(value) else {
                    refused.extend(omitted(
                        form,
                        value,
                        field.map(|field| &field.kind),
                        missing,
                    ));
                    continue;
                };
                refused.push(missing.refused(form, value, name, field, |needed| {
                    (format!(":{key}"), Way::Member(needed))
                }));
            }
        }
        (None, Syntax::Tuple(items)) => {
            refused.extend(parted(form, written, items, missing));
            for item in items {
                if missing.held(item).is_none() && option(item).is_none() {
                    refused.extend(omitted(form, item, None, missing));
                }
            }
        }
        _ => {}
    }
    refused
}

/// The member of a record that holds a page.
pub(super) const PAGE: &str = "html";

/// The refusal of the list `written` of `items`, for its first part that is a
/// plain variable that may be missing.
fn parted(form: &Syntax, written: &Syntax, items: &[Syntax], missing: &Missing) -> Option<Error> {
    let at = items.iter().position(|item| missing.held(item).is_some())?;
    let part = &items[at];
    if !is_last(items, at) {
        return Some(before_end(written, items, at));
    }
    let name = missing.held(part)?;
    Some(missing.refused(form, part, name, None, |_| {
        let ends = [&items[..at], &[super::apply("option", vec![part.clone()])]].concat();
        let ends = Syntax::Tuple(ends).to_string();
        (written.to_string(), Way::Last(ends))
    }))
}

/// The refusal of each list in `written` that marks a part `(option …)` that
/// isn't its last. Without its last part a list is shorter. Without another,
/// what stands behind it would stand in its place. An element of a page is no
/// list.
fn misplaced(written: &Syntax) -> Vec<Error> {
    match written {
        _ if is_data(written) => Vec::new(),
        Syntax::Tuple(items) => {
            let marked = |at: &usize| option(&items[*at]).is_some() && !is_last(items, *at);
            let at = (0..items.len()).find(marked);
            let inside = items.iter().flat_map(misplaced);
            let refused = at.map(|at| before_end(written, items, at));
            refused.into_iter().chain(inside).collect()
        }
        Syntax::Map(entries) => entries
            .iter()
            .filter(|(key, _)| member(key) != Some(PAGE))
            .flat_map(|(_, value)| misplaced(value))
            .collect(),
        Syntax::Application(_, operand) => {
            let parts = operand.items.iter().chain(operand.terms.values());
            parts.flat_map(misplaced).collect()
        }
        _ => Vec::new(),
    }
}

/// Whether the part at `at` is the last of the list of `items`, with no run of
/// others in it, `... ?rest`.
fn is_last(items: &[Syntax], at: usize) -> bool {
    let run = |item: &Syntax| is_rows(item) || rest_of(item).is_some();
    at + 1 == items.len() && !items.iter().any(run)
}

/// The refusal of the list `written` of `items`, whose part at `at` may be
/// missing and isn't its last.
fn before_end(written: &Syntax, items: &[Syntax], at: usize) -> Error {
    let held = |item: &Syntax| option(item).unwrap_or(item).clone();
    let mut rows = Vec::new();
    let mut members: Vec<(Syntax, Syntax)> = Vec::new();
    for (other, item) in items.iter().enumerate() {
        let value = held(item);
        if is_rows(item) || rest_of(item).is_some() {
            rows.push(item.clone());
        } else if let Some(name) = plain(&value).map(str::to_string) {
            let value = match other == at || option(item).is_some() {
                true => super::apply("option", vec![value]),
                false => value,
            };
            members.push((Syntax::Reference(name), value));
        }
    }
    let named = members.len() + rows.len() == items.len();
    if !rows.is_empty() {
        members.push((Syntax::Reference("rest".into()), Syntax::Tuple(rows)));
    }
    Error::PartMissing(
        written.to_string(),
        held(&items[at]).to_string(),
        named.then(|| Syntax::Map(members).to_string()),
    )
}

/// The variables of a rule that may hold nothing, and the type each is read as.
struct Missing {
    names: BTreeSet<String>,
    types: BTreeMap<String, Bound>,
}

impl Missing {
    /// What `premises` leave missing, `None` where there is nothing.
    fn of(premises: &[&Syntax], relations: &Relations) -> Option<Self> {
        let names = missing(premises);
        if names.is_empty() {
            return None;
        }
        let written: Vec<Syntax> = premises.iter().map(|premise| (*premise).clone()).collect();
        let types = super::view::types_written(&written, relations);
        Some(Missing { names, types })
    }

    fn has(&self, name: &str) -> bool {
        self.names.contains(name)
    }

    /// The variable that `value` is, where it may be missing.
    fn held<'a>(&self, value: &'a Syntax) -> Option<&'a str> {
        plain(value).filter(|name| self.has(name))
    }

    /// These but `name`.
    fn without(&self, name: Option<&str>) -> Self {
        let kept = self.names.iter().filter(|it| Some(it.as_str()) != name);
        Missing {
            names: kept.cloned().collect(),
            types: self.types.clone(),
        }
    }

    /// The refusal of `form`, which holds `value`, the variable `name`. `field`
    /// is what types it, and `at` says of what it needs what is written and the
    /// way out.
    fn refused(
        &self,
        form: &Syntax,
        value: &Syntax,
        name: &str,
        field: Option<&Field>,
        at: impl FnOnce(Option<String>) -> (String, Way),
    ) -> Error {
        let needed = field
            .filter(|field| !field.optional)
            .map(|field| super::apply("option", vec![field.kind.form()]).to_string());
        let kind = match (field, self.types.get(name)) {
            (Some(field), _) => field.kind.word(),
            (None, Some(Bound::Typed(kind))) => kind.word(),
            _ => None,
        };
        let (written, way) = at(needed);
        Error::WritesUnmarked(Box::new(Omitted {
            form: form.to_string(),
            written,
            value: value.to_string(),
            variable: format!("?{name}"),
            kind: kind.map(str::to_string),
            way,
        }))
    }
}

/// A value made of many rows, taken apart.
struct Folded<'a> {
    of: &'a Syntax,
    by: Option<&'a Syntax>,
    /// Whether it is one of them, a `max` or a `min`.
    picks: bool,
    /// The spread it is, `... (distinct ?x)` or `... (list ?x :by ?at)`.
    row: Option<&'a Syntax>,
}

impl<'a> Folded<'a> {
    fn of(tree: &'a Syntax) -> Option<Self> {
        if is_rows(tree) {
            let items = &tree.operand()?.items;
            return Some(Folded {
                of: items.first()?,
                by: items.get(1),
                picks: false,
                row: Gather::of(tree).is_none().then_some(tree),
            });
        }
        let word = tree.applies()?;
        let picks = matches!(word, "max" | "min");
        if !picks && !matches!(word, "count" | "distinct") {
            return None;
        }
        let (of, by) = match listed(tree) {
            Some((of, by)) => (of, Some(by)),
            None => (wrapped(tree, word)?, None),
        };
        Some(Folded {
            of,
            by,
            picks,
            row: None,
        })
    }
}

/// `premise` reading each of `there` as a value that is there, so that it holds
/// of no row without one.
fn present_in(premise: &Syntax, there: &BTreeSet<String>) -> Syntax {
    if let Some(held) = option(premise)
        && plain(held).is_some_and(|name| there.contains(name))
    {
        return held.clone();
    }
    match premise {
        _ if is_data(premise) => premise.clone(),
        Syntax::Map(entries) => Syntax::Map(
            entries
                .iter()
                .map(|(key, value)| (key.clone(), present_in(value, there)))
                .collect(),
        ),
        Syntax::Tuple(items) => {
            Syntax::Tuple(items.iter().map(|item| present_in(item, there)).collect())
        }
        Syntax::Application(operator, operand) => {
            let mut operand = operand.clone();
            let parts = operand.items.iter_mut().chain(operand.terms.values_mut());
            parts.for_each(|part| *part = present_in(part, there));
            Syntax::Application(operator.clone(), operand)
        }
        _ => premise.clone(),
    }
}

/// The refusal of each of `premises` that reads what may be missing of a
/// subject nothing says, with its place among them. `bound` are other
/// parts of what is asked that give a variable a value. It is asked of
/// premises that are refused for nothing else, which says more of them.
///
/// What says a subject is any other premise that names it. An optional one
/// says its value, `(?p :app/pal (option ?q))` for `?q`, once its own subject
/// is said: two that name only each other's say nothing. A subject is asked
/// for, as by any premise that reads `?q` plainly, so a row with no `?q` is
/// left out.
///
/// One whose subject is what another refused one reads follows from that
/// one, and is not refused, unless that one follows from it too: of two that
/// name only each other's, each is, whatever else is refused.
pub(crate) fn unbound(premises: &[&Syntax], bound: &[&Syntax]) -> Vec<(usize, Error)> {
    let mut said: Vec<String> = Vec::new();
    bound.iter().for_each(|node| node.variables(&mut said));
    let mut left = Vec::new();
    for (at, premise) in premises.iter().enumerate() {
        match fact_parts(premise) {
            Some((Some(subject), _, value)) if option(&value).is_some() => {
                left.push((at, subject, value));
            }
            _ => premise.variables(&mut said),
        }
    }
    loop {
        let before = left.len();
        left.retain(|(_, subject, value)| {
            let unsaid = match subject {
                Syntax::Variable(name) => !unwritten(name) && !said.contains(name),
                // `_` is an entity of its own, which nothing else can name.
                subject => **subject == Syntax::Blank,
            };
            if !unsaid {
                value.variables(&mut said);
            }
            unsaid
        });
        if left.len() == before {
            break;
        }
    }
    // Those whose value names the subject of `one`, those that say theirs,
    // and so on: what `one` follows from.
    let sources = |one: usize| {
        let mut from = BTreeSet::new();
        let mut open = vec![one];
        while let Some(at) = open.pop() {
            let Syntax::Variable(name) = left[at].1 else {
                continue;
            };
            for (other, (_, _, value)) in left.iter().enumerate() {
                let mut read = Vec::new();
                value.variables(&mut read);
                if read.contains(name) && from.insert(other) {
                    open.push(other);
                }
            }
        }
        from
    };
    let from: Vec<BTreeSet<usize>> = (0..left.len()).map(sources).collect();
    left.iter()
        .enumerate()
        .filter(|(at, _)| from[*at].iter().all(|source| from[*source].contains(at)))
        .map(|(_, read)| read)
        .map(|(at, subject, _)| {
            let error = Error::OnlyOptional(premises[*at].to_string(), subject.to_string());
            (*at, error)
        })
        .collect()
}

/// The refusal of `premise` where it reads into a plain variable a relation
/// claimed `(option …)`, and of each member of a record claimed so.
fn unmarked(premise: &Syntax, relations: &Relations) -> Vec<Error> {
    let Some((subject, relation, value)) = fact_parts(premise) else {
        return Vec::new();
    };
    let Some(label) = relation.as_label() else {
        return Vec::new();
    };
    let subject = subject.unwrap_or(&Syntax::Blank);
    let Ok(claim) = relations.fitting(label, subject, &value, false) else {
        return Vec::new();
    };
    // What is sent on the channel is a command, which is there or is not
    // read at all; a member of its record may be missing all the same.
    if claim.optional() && !claim.in_channel() && plain(&value).is_some() {
        let refused = refused(premise, label, &value, claim.value());
        return refused.into_iter().collect();
    }
    // What a concept no claim is written for may leave out is found from its
    // definitions, and one that arrives later may leave out more: nobody
    // said it, and a reader accepted before is accepted after.
    if claim.concept {
        return Vec::new();
    }
    unmarked_members(premise, &value, claim.value())
}

/// The refusal of `premise` for each member of the record `written` that it
/// reads into a plain variable, where `kind` says that the member may be
/// missing. A member is never a record itself, nor is an entry of a
/// keyed collection, so there is one level to look at.
fn unmarked_members(premise: &Syntax, written: &Syntax, kind: &Type) -> Vec<Error> {
    let (Syntax::Map(entries), Type::Record(members)) = (option(written).unwrap_or(written), kind)
    else {
        return Vec::new();
    };
    let refused = entries.iter().filter_map(|(key, value)| {
        let key = member(key)?;
        let (_, field) = members.iter().find(|(name, _)| name == key)?;
        let missing = field.optional && plain(value).is_some();
        missing.then(|| refused(premise, key, value, &field.kind))?
    });
    refused.collect()
}

/// The name of the variable that `value` is, typed or not. One the notation
/// made is no word of the author's.
fn plain(value: &Syntax) -> Option<&str> {
    let term = match (super::stating(value), written_type(value)) {
        (Some((_, term)), _) | (None, Some((_, term))) => term,
        (None, None) => value,
    };
    match term {
        Syntax::Variable(name) if !unwritten(name) => Some(name),
        _ => None,
    }
}

/// The refusal of `premise`, which reads `value` under `key` as if it were
/// always there, where its claim types it `(option KIND)`.
fn refused(premise: &Syntax, key: &str, value: &Syntax, kind: &Type) -> Option<Error> {
    Some(Error::ReadUnmarked(Box::new(Unmarked {
        premise: premise.to_string(),
        relation: format!(":{key}"),
        value: value.to_string(),
        variable: format!("?{}", plain(value)?),
        claim: super::apply("option", vec![kind.form()]).to_string(),
        kind: kind.word().map(str::to_string),
    })))
}

/// The refusal of each fact `core` writes that gives `(option …)` to what
/// its claim says always has a value, with its place among those asserted.
/// A relation of many values may have none, whatever its claim types them. A
/// rule that derives says it of the members of its conclusion itself.
pub(crate) fn unfit(core: &Core, relations: &Relations) -> Vec<(usize, Error)> {
    let deduces = core.kind == Kind::Deduce;
    let written = core.assert.iter().enumerate();
    let refused = written.filter_map(|(at, written)| {
        let (subject, relation, value) = fact_parts(&written.form)?;
        let label = relation.as_label()?;
        let subject = subject.unwrap_or(&Syntax::Blank);
        let claim = relations.fitting(label, subject, &value, false).ok()?;
        if let Some(held) = option(&value) {
            return (!takes_none(claim, deduces))
                .then(|| (at, always_there(label, held, claim.value())));
        }
        if deduces {
            return None;
        }
        Some((at, unfit_member(&value, claim.value())?))
    });
    refused.collect()
}

/// The refusal of `core` where each of the several facts it writes and
/// retracts may be missing: a rule writes one record of what it does, and
/// nothing is always in that one. Where they are all of one variable, it is
/// read as one that is there ([`present`]).
pub(crate) fn writes_nothing(core: &Core) -> Option<Error> {
    let written = |form: &Syntax| {
        let (_, _, value) = fact_parts(form)?;
        option(&value).cloned()
    };
    let mut all = core.assert.iter().chain(&core.retract);
    let first = all.next()?;
    let held = written(&first.form)?;
    let none = all.all(|fact| written(&fact.form).is_some());
    let alone = core.when.is_empty() && core.unless.is_empty();
    (core.kind != Kind::Deduce && none).then(|| match alone {
        // A statement goes on with nothing, so there is no "where".
        true => Error::Refused(format!(
            "{} says that a value may be missing, and no condition says whether it is: write \
             {}",
            first.form,
            match core.assert.is_empty() {
                true => "`_`, which takes what is there and is no fault where nothing is",
                false => "the value",
            }
        )),
        false => Error::Refused(format!(
            "{} is written only where {held} is there, and nothing else is written: keep the \
             rows that have it by a premise of its type, as in `(text {held})`, and write \
             `{held}`, or write beside it what is always there",
            first.form
        )),
    })
}

/// The refusal of the first member of the record `written` that is given
/// `(option …)` and typed by `kind` without it.
fn unfit_member(written: &Syntax, kind: &Type) -> Option<Error> {
    let (Syntax::Map(entries), Type::Record(members)) = (written, kind) else {
        return None;
    };
    entries.iter().find_map(|(key, value)| {
        let key = member(key)?;
        let (_, field) = members.iter().find(|(name, _)| name == key)?;
        match option(value) {
            Some(held) => (!field.optional).then(|| always_there(key, held, &field.kind)),
            None => unfit_member(value, &field.kind),
        }
    })
}

fn always_there(key: &str, held: &Syntax, kind: &Type) -> Error {
    Error::WritesOptional(
        format!(":{key} (option {held})"),
        kind.form().to_string(),
        held.to_string(),
    )
}

/// The one variable that each fact `core` concludes, writes and retracts is
/// marked to be of, `(option ?x)`; empty where one is of anything else.
fn sole(core: &Core) -> BTreeSet<String> {
    let mut found = BTreeSet::new();
    for fact in core.assert.iter().chain(&core.retract) {
        let value = fact_parts(&fact.form).map(|(_, _, value)| value);
        match value.as_ref().and_then(option).and_then(plain) {
            Some(name) => found.insert(name.to_string()),
            None => return BTreeSet::new(),
        };
    }
    if found.len() > 1 {
        BTreeSet::new()
    } else {
        found
    }
}

/// `core` with `(option VALUE)` written as the value, where it is one: what
/// a macro was given for a variable it marks. A variable that may be missing
/// stands marked.
pub(crate) fn present(core: &Core) -> Core {
    fn plain(value: &Syntax) -> Syntax {
        match (option(value), value) {
            (Some(Syntax::Variable(_) | Syntax::Blank), _) => value.clone(),
            (Some(held), _) if written_type(held).is_none() => plain(held),
            (None, Syntax::Map(entries)) => Syntax::Map(
                entries
                    .iter()
                    .map(|(key, value)| (key.clone(), plain(value)))
                    .collect(),
            ),
            _ => value.clone(),
        }
    }
    let mut core = core.clone();
    // Where every fact a rule concludes, writes or retracts is of one variable
    // that may be missing, there is nothing to do without it: it is read as
    // one that is there.
    let there = sole(&core);
    if !there.is_empty() {
        for fact in core.assert.iter_mut().chain(&mut core.retract) {
            if let Syntax::Application(_, operand) = &mut fact.form {
                for item in &mut operand.items {
                    if let Some(held) = option(item) {
                        *item = held.clone();
                    }
                }
            }
        }
    }
    if core.kind != Kind::Deduce {
        for written in &mut core.assert {
            if let Syntax::Application(_, operand) = &mut written.form {
                operand
                    .items
                    .iter_mut()
                    .for_each(|item| *item = plain(item));
            }
        }
    }
    if !there.is_empty() {
        for premise in &mut core.when {
            premise.form = present_in(&premise.form, &there);
        }
    }
    core
}

/// What is said of a premise that reads as if it were always there what its
/// claim says may be missing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unmarked {
    /// The premise, as written.
    pub premise: String,
    /// The relation or the member of a record, `:app/nick`.
    pub relation: String,
    /// The value, as written.
    pub value: String,
    /// The variable it binds, `?nick`.
    pub variable: String,
    /// The type its claim gives it, `(option text)`.
    pub claim: String,
    /// The word of the claim's type, where it is one a premise tests.
    pub kind: Option<String>,
}

impl std::fmt::Display for Unmarked {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Unmarked {
            premise,
            relation,
            value,
            variable,
            claim,
            kind,
        } = self;
        write!(
            f,
            "{premise} reads {relation} as if it always had a value, and its concept types it \
             `{claim}`: write `(option {value})`, which gives a row with the value or with none"
        )?;
        match kind {
            Some(kind) => write!(
                f,
                ", and add the premise `({kind} {variable})` to keep only the rows with one"
            ),
            None => Ok(()),
        }
    }
}

/// What is said of a value that holds in a plain variable what may be missing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Omitted {
    /// The fact or the premise that holds the value, as written.
    pub form: String,
    /// Where in it the variable is: the member, `:nick`, the fold, `(count
    /// ?nick)`, or the value itself.
    pub written: String,
    /// The value, as written.
    pub value: String,
    /// The variable it holds, `?nick`.
    pub variable: String,
    /// The word of the value's type, where it is one a premise tests.
    pub kind: Option<String>,
    /// What to write in its place.
    pub way: Way,
}

/// How a value that may be missing is written where one stood in a plain
/// variable.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Way {
    /// The member of a record, with what would type it otherwise, `(option
    /// text)`, where it has to be there.
    Member(Option<String>),
    /// The whole of what a rule concludes, writes or retracts, by that word,
    /// with its mark.
    Whole(&'static str, String),
    /// The list with the mark on its last part, `[?name (option ?nick)]`.
    Last(String),
    /// The row after the dots with its mark, `... (distinct (option ?nick))`.
    Row(String),
    /// No way but to keep the rows that have it: the concept needs it.
    Kept,
}

impl std::fmt::Display for Omitted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Omitted {
            form,
            written,
            value,
            variable,
            kind,
            way,
        } = self;
        let keep = kind.as_ref().map(|kind| {
            format!("add the premise `({kind} {variable})` to keep only the rows with one")
        });
        let or = keep
            .as_ref()
            .map_or(String::new(), |keep| format!(", or {keep}"));
        match way {
            Way::Member(None) => write!(
                f,
                "{form} gives {written} as if {variable} always had a value, and only an \
                 `(option …)` reads it: write `{written} (option {value})`, which leaves \
                 {written} out where there is none{or}"
            ),
            Way::Member(Some(optional)) => {
                write!(
                    f,
                    "{form} needs {written}, and {variable} may have no value, since only an \
                     `(option …)` reads it: "
                )?;
                if let Some(keep) = keep {
                    write!(f, "{keep}, or ")?;
                }
                write!(
                    f,
                    "declare {written} as `{optional}` and write `{written} (option {value})`"
                )
            }
            Way::Whole(done, marked) => write!(
                f,
                "{form} is {done} as if {variable} always had a value, and only an `(option …)` \
                 reads it: write `{marked}`, by which it is not {done} where there is none{or}"
            ),
            Way::Last(marked) => write!(
                f,
                "`{written}` holds {variable} as if it always had a value, and only an `(option \
                 …)` reads it: write `{marked}`, which ends before it where there is none{or}"
            ),
            Way::Row(marked) => write!(
                f,
                "`{written}` lists {variable} as if it always had a value, and only an `(option \
                 …)` reads it: write `{marked}`, which leaves the row out where there is none{or}"
            ),
            Way::Kept => write!(
                f,
                "{form} needs a value, and {variable} may have none, since only an `(option …)` \
                 reads it: {}",
                keep.unwrap_or_else(|| "read it without `option`".to_string())
            ),
        }
    }
}
