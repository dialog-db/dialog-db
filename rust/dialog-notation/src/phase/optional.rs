//! What reads a relation whose value may be missing.
//!
//! A premise reads such a relation by `(option ?x)`, and gives its subject a
//! row either way, with the value or with none:
//!
//! ```clj
//! (concept :app/nick :the demo.app/nick :as (option text))
//! (select (?p :app/name ?name) (?p :app/nick (option ?nick)))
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
//! not say so.
//!
//! `(some ?x)` takes the value too, and skips where there is none
//! ([`super::some`]). What needs a value to work with says it, a formula, a
//! comparison, another premise, a `max`, and a plain variable there is refused
//! ([`used`]). A variable that `(some ?x)` or a type, `(text ?x)`, reads in a
//! condition is there in every row, and stands plain elsewhere.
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
use super::fold::is_folded;
use super::view::Bound;
use super::{
    fact_parts, formula_parts, is_data, listing, member, option, some, wrapped, written_type,
};
use crate::Error;
use crate::pattern::collected::CollectedError;
use crate::pattern::rest_of;
use crate::primitive::{LIST, listed};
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
    unsaid.extend(used(premises, premises, relations));
    for (at, premise) in premises.iter().enumerate() {
        let inside = misplaced(premise).into_iter().chain(unaligned(premise));
        unsaid.extend(inside.map(|error| (at, error)));
    }
    unsaid
}

/// The refusal of each of `asked` that asks for the value of a variable that
/// may have none where `premises` hold, with its place: a formula, a
/// comparison or another condition says by `(some ?x)` that it has no row
/// without one. A test of its type, `(text ?x)`, says so by itself.
pub(crate) fn used(
    asked: &[&Syntax],
    premises: &[&Syntax],
    relations: &Relations,
) -> Vec<(usize, Error)> {
    let written: Vec<Syntax> = premises.iter().map(|premise| (*premise).clone()).collect();
    let names = may_miss(&written);
    if names.is_empty() {
        return Vec::new();
    }
    let types = super::view::types_written(&written, relations);
    let missing = Missing { names, types };
    let given = given(premises);
    let mut refused = Vec::new();
    for (at, premise) in asked.iter().enumerate() {
        if written_type(premise).is_some()
            || folded(premise)
            || (record_equal(premise).is_some() && builds(asked, &given, at))
        {
            continue;
        }
        let source = coalesced(premise);
        // A source `(text ?x)` is no term, and is refused as that.
        if source.is_some_and(|source| written_type(source).is_some()) {
            continue;
        }
        let mut plainly = Vec::new();
        plain_in(premise, &mut plainly);
        plainly.sort();
        plainly.dedup();
        for name in plainly.iter().filter(|name| missing.has(name)) {
            let variable = Syntax::Variable(name.clone());
            let way = match source.is_some_and(|source| *source == variable) {
                true => Way::Source,
                false => Way::Used,
            };
            let error = missing.refused(premise, &variable, name, None, |_| (name.clone(), way));
            refused.push((at, error));
        }
    }
    refused
}

/// The variables that `(option ?x)` reads in `premises`, all that must hold
/// together, and none of these says is there.
pub(super) fn may_miss(premises: &[Syntax]) -> BTreeSet<String> {
    let mut may = BTreeSet::new();
    let mut there = Vec::new();
    for premise in premises {
        marks(premise, &mut |mark, name| match mark {
            Mark::Option => {
                may.insert(name.to_string());
            }
            Mark::Some => there.push(name.to_string()),
        });
        if let Some((_, Syntax::Variable(name))) = written_type(premise) {
            there.push(name.clone());
        }
        if folded(premise) {
            plain_in(premise, &mut there);
        }
    }
    may.retain(|name| !there.contains(name));
    may
}

/// Whether `premise` is one a read that folds, `(?s :item/size* (count ?n))`,
/// was made into. What it gives a value to is always there.
fn folded(premise: &Syntax) -> bool {
    let read = fact_parts(premise).and_then(|(_, relation, _)| member(relation).map(is_folded));
    let made =
        |source: &Syntax| matches!(source, Syntax::Variable(name) if name.ends_with("fold]"));
    read.unwrap_or(false) || coalesced(premise).is_some_and(made)
}

/// `value` without the `(option …)` or the `(some …)` around it.
pub(super) fn unmarked(value: &Syntax) -> &Syntax {
    option(value).or_else(|| some(value)).unwrap_or(value)
}

/// The source of `premise`, a `coalesce`.
fn coalesced(premise: &Syntax) -> Option<&Syntax> {
    let (Syntax::Map(entries), "coalesce", _) = formula_parts(premise)? else {
        return None;
    };
    let source = entries
        .iter()
        .find(|(key, _)| member(key) == Some("source"));
    source.map(|(_, value)| value)
}

/// How a condition says of a variable that it may be missing.
enum Mark {
    /// `(option ?x)`.
    Option,
    /// `(some ?x)`.
    Some,
}

/// Each variable that `premise` marks, but a member of a record it builds and
/// the source of a `coalesce`, which read nothing.
fn marks(premise: &Syntax, found: &mut dyn FnMut(Mark, &str)) {
    fn walk(node: &Syntax, reads: bool, found: &mut dyn FnMut(Mark, &str)) {
        match node {
            _ if is_data(node) => {}
            _ if let Some(held) = option(node) => {
                if let (true, Some(name)) = (reads, plain(held)) {
                    found(Mark::Option, name);
                }
            }
            _ if let Some(held) = some(node) => {
                if let Some(name) = plain(held) {
                    found(Mark::Some, name);
                }
            }
            Syntax::Map(entries) => entries
                .iter()
                .for_each(|(_, value)| walk(value, reads, found)),
            Syntax::Tuple(items) => items.iter().for_each(|item| walk(item, reads, found)),
            Syntax::Application(operator, operand) => {
                walk(operator, reads, found);
                let parts = operand.items.iter().chain(operand.terms.values());
                parts.for_each(|part| walk(part, reads, found));
            }
            _ => {}
        }
    }
    if premise.applies() != Some("unless") {
        walk(premise, formula_parts(premise).is_none(), found);
    }
}

/// The variables that stand in `node` without a mark.
fn plain_in(node: &Syntax, into: &mut Vec<String>) {
    match node {
        _ if is_data(node) || option(node).is_some() || some(node).is_some() => {}
        _ if let Some(name) = plain(node) => into.push(name.to_string()),
        Syntax::Map(entries) => entries.iter().for_each(|(key, value)| {
            plain_in(key, into);
            plain_in(value, into);
        }),
        Syntax::Tuple(items) => items.iter().for_each(|item| plain_in(item, into)),
        Syntax::Application(operator, operand) => {
            plain_in(operator, into);
            let parts = operand.items.iter().chain(operand.terms.values());
            parts.for_each(|part| plain_in(part, into));
        }
        _ => {}
    }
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
fn given(premises: &[&Syntax]) -> BTreeSet<String> {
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
fn missing(premises: &[&Syntax]) -> BTreeSet<String> {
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
                    .filter(|(key, _)| member(key) != Some("source"));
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
                    let marked = match takes {
                        true => marked("option", &value),
                        false => marked(super::SOME, &value),
                    };
                    let done = match (deduces, asserts) {
                        (true, _) => "concluded",
                        (false, true) => "written",
                        (false, false) => "retracted",
                    };
                    let way = Way::Whole(done, marked);
                    (value.to_string(), way)
                }));
            }
            refused.extend(errors.into_iter().map(|error| (asserts, at, error)));
        }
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

/// `value` with the mark `word` on it, `(option VALUE)`, as it is written.
fn marked(word: &str, value: &Syntax) -> String {
    super::apply(word, vec![value.clone()]).to_string()
}

/// The refusal of `form` for each place in `written`, the value it holds, that
/// says in a plain variable what is one of `missing`: a member of a record,
/// also of one inside another, what a `count`, a `distinct` or a pick is of,
/// and a row after the dots with its key. `kind` is what the value is typed.
fn omitted(form: &Syntax, written: &Syntax, kind: Option<&Type>, missing: &Missing) -> Vec<Error> {
    let mut refused = Vec::new();
    match (Folded::of(written), written) {
        (Some(folded), _) => {
            let marked = |word| folded.said(&folded.marked(word, &|name| missing.has(name)));
            for (of, place) in [(Some(folded.of), Place::Of), (folded.by, Place::By)] {
                let Some(of) = of else { continue };
                match missing.held(of) {
                    Some(name) => refused.push(missing.refused(form, of, name, None, |_| {
                        let way = match folded.counts() {
                            true => Way::Counted(marked("option"), marked(super::SOME)),
                            false => Way::Passed(marked(super::SOME)),
                        };
                        (folded.said(folded.tree), way)
                    })),
                    None if place == Place::Of => {
                        let ranked = folded.by.and_then(|by| plain(super::unmarked(by)));
                        // The member a record is picked by is asked as what
                        // it is picked by.
                        let rest = missing.without(ranked.filter(|_| folded.how == How::Pick));
                        refused.extend(omitted(form, of, None, &rest));
                    }
                    None => {}
                }
            }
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
        let ends = |word| {
            let last = super::apply(word, vec![part.clone()]);
            Syntax::Tuple([&items[..at], &[last]].concat()).to_string()
        };
        let way = Way::Last(ends("option"), ends(super::SOME));
        (written.to_string(), way)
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
            unranked(written)
                .into_iter()
                .chain(parts.flat_map(misplaced))
                .collect()
        }
        _ => Vec::new(),
    }
}

/// The refusal of `written`, a pick, that goes by what may be missing: of
/// those with none, none is the greatest.
fn unranked(written: &Syntax) -> Option<Error> {
    let folded = Folded::of(written).filter(|folded| folded.how == How::Pick)?;
    let by = folded.by.unwrap_or(folded.of);
    option(by)?;
    let some = folded.with(&|part| match part == by {
        true => super::apply(super::SOME, vec![super::unmarked(part).clone()]),
        false => part.clone(),
    });
    Some(Error::Refused(format!(
        "`{}` picks by what may be missing, and none is the greatest or the least of those with \
         none: write `{}`, which picks among those with one",
        folded.said(written),
        folded.said(&some)
    )))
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
        let (written, way) = at(needed);
        Error::WritesUnmarked(Box::new(Omitted {
            form: form.to_string(),
            written,
            value: value.to_string(),
            variable: format!("?{name}"),
            way,
        }))
    }
}

/// Which part of a fold a variable is.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Place {
    /// What it is of.
    Of,
    /// What it goes by.
    By,
}

/// What a fold does with the rows it is over.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum How {
    /// `(count ?x)` or `(distinct ?x)`.
    Gather,
    /// `(max ?x)`, `(max ?t :by ?x)` or a `min` of either.
    Pick,
    /// `... (distinct ?x)`, `... {?at ?x}` or `(list ?x :by ?at)`.
    Row,
}

/// A value made of many rows, taken apart.
pub(super) struct Folded<'a> {
    pub(super) tree: &'a Syntax,
    pub(super) how: How,
    pub(super) of: &'a Syntax,
    pub(super) by: Option<&'a Syntax>,
}

impl<'a> Folded<'a> {
    pub(super) fn of(tree: &'a Syntax) -> Option<Self> {
        let made = |how, of, by| Some(Folded { tree, how, of, by });
        if is_rows(tree) {
            let how = Gather::of(tree).map_or(How::Row, |_| How::Gather);
            let items = &tree.operand()?.items;
            return made(how, items.first()?, items.get(1));
        }
        let how = match tree.applies()? {
            "count" | "distinct" => How::Gather,
            "max" | "min" => How::Pick,
            LIST => How::Row,
            _ => return None,
        };
        match listed(tree) {
            Some((of, by)) => made(how, of, Some(by)),
            None => made(how, wrapped(tree, tree.applies()?)?, None),
        }
    }

    /// The fold with the mark on each part of it that is a variable `may`
    /// says of.
    fn marked(&self, word: &str, may: &dyn Fn(&str) -> bool) -> Syntax {
        self.with(&|part| match plain(part) {
            Some(name) if may(name) => super::apply(word, vec![part.clone()]),
            _ => part.clone(),
        })
    }

    /// `tree`, this fold or one made of it, as an author writes it: where a
    /// record is picked by a member of it, that member, `:amount (max ?a)`.
    fn said(&self, tree: &Syntax) -> String {
        let picked = |by: &Syntax| {
            let Syntax::Map(entries) = self.of else {
                return None;
            };
            let (key, _) = entries.iter().find(|(_, value)| Some(value) == self.by)?;
            let pick = super::apply(tree.applies()?, vec![by.clone()]);
            Some(format!(":{} {pick}", member(key)?))
        };
        let by = listed(tree).filter(|_| self.how == How::Pick);
        by.and_then(|(_, by)| picked(by))
            .unwrap_or_else(|| said(tree))
    }

    /// Whether it is how many there are.
    pub(super) fn counts(&self) -> bool {
        Gather::of(self.tree) == Some(Gather::Count) || self.tree.applies() == Some("count")
    }

    /// The fold with what it is of and what it goes by each as `part` gives it.
    pub(super) fn with(&self, part: &dyn Fn(&Syntax) -> Syntax) -> Syntax {
        self.with_each(part(self.of), self.by.map(part))
    }

    /// The fold of `of`, by `by`.
    pub(super) fn with_each(&self, of: Syntax, by: Option<Syntax>) -> Syntax {
        let mut tree = self.tree.clone();
        if let Syntax::Application(_, operand) = &mut tree {
            let last = operand.items.len() - 1;
            operand.items[0] = of;
            if let Some(by) = by {
                operand.items[last] = by;
            }
        }
        tree
    }
}

/// `premise` reading each of `there` as a value that is there, so that it holds
/// of no row without one.
pub(super) fn present_in(premise: &Syntax, there: &BTreeSet<String>) -> Syntax {
    read_as(premise, there, &Syntax::clone)
}

/// `premise` with what `said` gives in the place of the mark on each of `there`
/// that it reads `(option ?x)`.
pub(super) fn read_as(
    premise: &Syntax,
    there: &BTreeSet<String>,
    said: &dyn Fn(&Syntax) -> Syntax,
) -> Syntax {
    if let Some(held) = option(premise)
        && plain(held).is_some_and(|name| there.contains(name))
    {
        return said(held);
    }
    match premise {
        _ if is_data(premise) => premise.clone(),
        Syntax::Map(entries) => Syntax::Map(
            entries
                .iter()
                .map(|(key, value)| (key.clone(), read_as(value, there, said)))
                .collect(),
        ),
        Syntax::Tuple(items) => {
            let read = items.iter().map(|item| read_as(item, there, said));
            let mut read: Vec<Syntax> = read.collect();
            // A part of a list is there only where those before it are.
            let last = (items.iter().zip(&read)).rposition(|(item, read)| item != read);
            for item in read.iter_mut().take(last.unwrap_or(0)) {
                if let Some(held) = option(item) {
                    *item = said(held);
                }
            }
            Syntax::Tuple(read)
        }
        Syntax::Application(operator, operand) => {
            let mut operand = operand.clone();
            let parts = operand.items.iter_mut().chain(operand.terms.values_mut());
            parts.for_each(|part| *part = read_as(part, there, said));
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
                left.push((at, some(subject).unwrap_or(subject), value));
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

/// `value`, what a rule that is stored reads of a relation `claim` types, with
/// `(some ?x)` on each plain variable in it that may be missing by `claim`:
/// where a premise that reads it so is refused ([`unmarked`]), what it is
/// written as. `None` where there is none.
#[cfg(feature = "repository")]
pub(crate) fn there(value: &Syntax, claim: &Claim) -> Option<Syntax> {
    let some = |value: &Syntax| super::apply(super::SOME, vec![value.clone()]);
    if claim.optional() && !claim.in_channel() && plain(value).is_some() {
        return Some(some(value));
    }
    let (Syntax::Map(entries), Type::Record(members)) = (value, claim.value()) else {
        return None;
    };
    let missing = |key: &Syntax, value: &Syntax| {
        let field = member(key).and_then(|key| members.iter().find(|(name, _)| name == key));
        field.is_some_and(|(_, field)| field.optional) && plain(value).is_some()
    };
    let any = entries.iter().any(|(key, value)| missing(key, value));
    let marked = entries
        .iter()
        .map(|(key, value)| match missing(key, value) {
            true => (key.clone(), some(value)),
            false => (key.clone(), value.clone()),
        });
    (any && !claim.concept).then(|| Syntax::Map(marked.collect()))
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
pub(super) fn plain(value: &Syntax) -> Option<&str> {
    let term = match (listing(value), written_type(value)) {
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
    plain(value)?;
    Some(Error::ReadUnmarked(Box::new(Unmarked {
        premise: premise.to_string(),
        relation: format!(":{key}"),
        value: value.to_string(),
        claim: super::apply("option", vec![kind.form()]).to_string(),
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
    (core.kind != Kind::Deduce && none).then(|| {
        Error::Refused(format!(
            "{} is written only where {held} is there, and nothing else is written: keep the \
             rows that have it by a premise of its type, as in `(text {held})`, and write \
             `{held}`, or write beside it what is always there",
            first.form
        ))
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
    let mut core = super::some::taken(core);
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
    /// The type its claim gives it, `(option text)`.
    pub claim: String,
}

impl std::fmt::Display for Unmarked {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Unmarked {
            premise,
            relation,
            value,
            claim,
        } = self;
        write!(
            f,
            "{premise} reads {relation} as if it always had a value, and its concept types it \
             `{claim}`: write `(option {value})`, which gives a row with the value or with none, \
             or `(some {value})`, which gives only the rows with one"
        )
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
    /// The count with either mark, `(count (option ?nick))` and `(count (some
    /// ?nick))`.
    Counted(String, String),
    /// What else is made of many rows with its mark, `(max (some ?age))`.
    Passed(String),
    /// The whole of what a rule concludes, writes or retracts, by that word,
    /// with its mark.
    Whole(&'static str, String),
    /// The list with either mark on its last part, `[?name (option ?nick)]`
    /// and `[?name (some ?nick)]`.
    Last(String, String),
    /// A condition that asks for the value.
    Used,
    /// The source of a `coalesce`, which is for a value that is missing.
    Source,
}

impl std::fmt::Display for Omitted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Omitted {
            form,
            written,
            value,
            variable,
            way,
        } = self;
        let only = format!(
            "as if {variable} always had a value, and only an `(option …)` reads it: write"
        );
        // A condition reads it too, so the mark isn't alone in that.
        let beside = format!(
            "as if {variable} always had a value, and an `(option …)` says that it may have \
             none: write"
        );
        match way {
            Way::Member(None) => write!(
                f,
                "{form} gives {written} {only} `{written} (option {value})`, which leaves \
                 {written} out where there is none, or `{written} (some {value})`, which skips \
                 the whole there"
            ),
            Way::Member(Some(optional)) => write!(
                f,
                "{form} needs {written}, and {variable} may have no value, since only an \
                 `(option …)` reads it: write `{written} (some {value})`, which skips the whole \
                 where there is none, or declare {written} as `{optional}` and write `{written} \
                 (option {value})`"
            ),
            Way::Counted(option, some) => write!(
                f,
                "`{written}` counts {only} `{option}`, which counts a missing value as one, or \
                 `{some}`, which counts the values there are"
            ),
            Way::Passed(marked) => write!(
                f,
                "`{written}` takes each {only} `{marked}`, which passes over what has none"
            ),
            Way::Whole(done, marked) => write!(
                f,
                "{form} is {done} {only} `{marked}`, by which it is not {done} where there is none"
            ),
            Way::Last(option, some) => write!(
                f,
                "`{written}` holds each part {only} `{option}`, which ends before it where there \
                 is none, or `{some}`, which skips the whole there"
            ),
            Way::Used => write!(
                f,
                "{form} takes {variable} {beside} `(some {value})`, which holds only where there \
                 is one"
            ),
            Way::Source => write!(
                f,
                "{form} takes {variable} {beside} `:source (option {value})`"
            ),
        }
    }
}
