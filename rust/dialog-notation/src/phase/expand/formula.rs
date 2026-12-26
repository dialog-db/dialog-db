//! Formulas over syntax: what a rule about syntax computes of the parts
//! its pattern took, where a pattern cannot say it. A formula is a
//! premise of the rule, written as a formula is in any rule, `(input
//! name output)`: `input` is filled from what the rule has bound so far,
//! the formula is worked out over it, and `output` is matched against
//! what it gives as a pattern is, binding its variables for the rule's
//! template. A formula that gives nothing leaves the rule unapplied, as
//! a test that fails does; one that refuses refuses the form.
//!
//! | formula | gives |
//! |---|---|
//! | `syntax/bound` | a concept whose head's field is a variable an `=` among its premises binds to a list written out, as the concept whose head holds the list, put wherever the variable is written ([`bound`]) |
//! | `syntax/min-field` | as `syntax/max-field`, a field `(min ?rank)` ([`min_field`]) |
//! | `syntax/max-field` | a concept's head record that elects by a field, `{:rank (max ?rank) …}`: the rank variable, the record, and the attributes the election keeps its candidates under ([`max_field`]) |
//! | `syntax/effect` | an effect's head and body as the parts of the `induce` it is: the relation it fires on, its premises, and what it asserts and retracts ([`effect`]) |
//!
//! A pattern takes a form apart where its shape says where each part
//! is. Which field of a head record elects, and which premise binds a
//! head's field to a list, no shape says, so it is worked out here.

use std::collections::BTreeMap;

use crate::Error;
use crate::syntax::Syntax;

use super::super::{apply_parts, fact_parts, formula_parts, member};

/// The formulas a rule about syntax may name.
pub(crate) const FORMULAS: [&str; 4] = [BOUND, MAX_FIELD, MIN_FIELD, EFFECT];

/// The formula that puts the list a concept's premise binds a field of
/// its head to in the head, and wherever else the field's variable is
/// written (`prelude.clj`, `:bound`).
const BOUND: &str = "syntax/bound";

/// The formula that splits a head record electing by a field
/// (`prelude.clj`, `:max-field`).
const MAX_FIELD: &str = "syntax/max-field";

/// The formula that splits a head record electing by its least field
/// (`prelude.clj`, `:min-field`).
const MIN_FIELD: &str = "syntax/min-field";

/// The formula that splits an effect's body into its premises and its
/// writes (`prelude.clj`, `:effect`).
const EFFECT: &str = "syntax/effect";

/// The formula `name` worked out over `input`: what it gives, `None`
/// where it gives nothing.
pub(crate) fn evaluate(name: &str, input: &Syntax) -> Result<Option<Syntax>, Error> {
    match name {
        BOUND => bound(input),
        MAX_FIELD => max_field(input),
        MIN_FIELD => min_field(input),
        EFFECT => effect(input),
        other => Err(Error::Refused(format!(
            "{other} is no formula over syntax: the formulas are {}",
            FORMULAS
                .iter()
                .map(|name| format!("`{name}`"))
                .collect::<Vec<_>>()
                .join(", ")
        ))),
    }
}

/// What working the formula `name` out over `input` walks, for the fuel
/// it burns ([`crate::pattern::burn`]): `input` once, and for
/// `syntax/bound` once more for each field of the head's record it may
/// put a list in, each field compared with the others. Counted no
/// further than past `most`.
pub(crate) fn cost(name: &str, input: &Syntax, most: usize) -> usize {
    let size = crate::pattern::bulk_upto(input, most);
    let fields = match (name, part(input, "head")) {
        (BOUND, Some(Syntax::Application(_, parts))) => match parts.items.get(1) {
            Some(Syntax::Map(entries)) => entries.len(),
            _ => 0,
        },
        _ => 0,
    };
    size.saturating_mul(1 + fields)
        .saturating_add(fields.saturating_mul(fields))
}

/// Whether `name` is a formula over syntax.
pub(crate) fn is_formula(name: &str) -> bool {
    FORMULAS.contains(&name)
}

/// The member `name` of the record `input`.
fn part<'a>(input: &'a Syntax, name: &str) -> Option<&'a Syntax> {
    match input {
        Syntax::Map(entries) => entries
            .iter()
            .find(|(key, _)| member(key) == Some(name))
            .map(|(_, value)| value),
        _ => None,
    }
}

/// `syntax/bound`: a concept whose head's record holds a field that is
/// a variable one `=` among its premises binds to a list written out,
/// `(?view = [:ul ... #{[:li ?title]}])`, as the concept whose head holds
/// the list, its spreads of rows read as the repeats a shape reads
/// (`crate::view::shape::spread`), and the premises but that one, each
/// with the list put where the variable is written ([`put`]). Whatever
/// the field is named: nothing here knows a display.
///
/// ```clj
/// ({:head (?list :list/view {:html ?view})
///   :body [(?list :list/item* ?todo)
///          (?todo :todo/title ?title)
///          (?view = [:ul ... #{[:li ?title]}])]}
///  syntax/bound
///  {:head (?list :list/view {:html [:ul ... #{[:li ?title]}]})
///   :body [(?list :list/item* ?todo) (?todo :todo/title ?title)]})
/// ```
///
/// The concept answers what it answers with the premise kept: a premise
/// that reads the variable reads the list, `(?p :app/cached ?view)` the
/// fact whose value is the list. The field bound twice, one of them to a
/// list, is refused, [`Error::BoundTwice`] ([`bound_at`]); a premise
/// reading the variable where the list cannot be put,
/// [`Error::Unsubstituted`]. A head with no such field gives nothing.
fn bound(input: &Syntax) -> Result<Option<Syntax>, Error> {
    let (Some(Syntax::Application(subject, parts)), Some(Syntax::Tuple(body))) =
        (part(input, "head"), part(input, "body"))
    else {
        return Ok(None);
    };
    let [relation, value @ Syntax::Map(entries)] = parts.items.as_slice() else {
        return Ok(None);
    };
    if !parts.terms.is_empty() || relation.as_label().is_none() {
        return Ok(None);
    }
    let mut variables: Vec<&str> = Vec::new();
    for (_, entry) in entries {
        if let Syntax::Variable(name) = entry
            && !variables.contains(&name.as_str())
        {
            variables.push(name);
        }
    }
    let mut value = value.clone();
    let mut body = body.clone();
    let mut changed = false;
    for variable in variables {
        let Some(at) = bound_at(variable, &body).map_err(|(_, error)| error)? else {
            continue;
        };
        let binding = body.remove(at);
        let Some((_, _, list)) = formula_parts(&binding) else {
            continue;
        };
        let list = crate::view::shape::spread::collapsed(list).map_err(Error::from)?;
        if mentions(subject, variable) {
            return Err(Error::Unsubstituted(
                variable.to_string(),
                binding.to_string(),
                part(input, "head")
                    .map(ToString::to_string)
                    .unwrap_or_default(),
            ));
        }
        let given = BTreeMap::from([(variable.to_string(), list.clone())]);
        // What is made burns fuel as it is made: the list is copied into
        // every place the variable is written, so what a body of `k`
        // premises each naming it makes is `k` lists. Out of fuel, the
        // formula gives up, and its caller refuses the form.
        if !burn_put(&value, variable, &list) {
            return Ok(None);
        }
        value = crate::view::shape::filled(&value, &given);
        let mut put_in = Vec::with_capacity(body.len());
        for premise in &body {
            if !burn_put(premise, variable, &list) {
                return Ok(None);
            }
            put_in.push(put(premise, variable, &list, &binding)?);
        }
        body = put_in;
        changed = true;
    }
    if !changed {
        return Ok(None);
    }
    let head = Syntax::Application(
        subject.clone(),
        crate::syntax::Parameters {
            items: vec![relation.clone(), value],
            terms: Default::default(),
        },
    );
    let named = |name: &str| Syntax::Reference(name.to_string());
    Ok(Some(Syntax::Map(vec![
        (named("head"), head),
        (named("body"), Syntax::Tuple(body)),
    ])))
}

/// `syntax/effect`: an effect's head, a fact, and its body, as the parts
/// of the `induce` it is: the relation the head is of, `:on`, which the
/// effect fires on; each `(assert FACT)` of the body under `:assert` and
/// each `(retract FACT)` under `:retract`, as written; and every other
/// part of the body, its premises, under `:when`. The head is a premise
/// too, and the template puts it there.
///
/// ```clj
/// ({:head (?todo :todo/toggle! {})
///   :body [(?todo :todo/status ?s) (?s boolean/not ?next)
///          (assert (?todo :todo/status ?next))]}
///  syntax/effect
///  {:on :todo/toggle!
///   :when [(?todo :todo/status ?s) (?s boolean/not ?next)]
///   :assert [(?todo :todo/status ?next)]
///   :retract []})
/// ```
///
/// A head that is no fact of a relation, or a body that writes nothing,
/// gives nothing: the prelude's rules after it refuse the effect. A write
/// of the body that is not one fact, `(assert A B)` or `(assert (…) :in
/// :session)`, is refused, saying how it is written ([`miswritten`]), and
/// so is an `assert*` or `retract*` among it, [`Error::Retired`].
fn effect(input: &Syntax) -> Result<Option<Syntax>, Error> {
    let (Some(head), Some(Syntax::Tuple(body))) = (part(input, "head"), part(input, "body")) else {
        return Ok(None);
    };
    let Some(on) = fact_parts(head)
        .map(|(_, relation, _)| relation)
        .filter(|relation| relation.as_label().is_some())
    else {
        return Ok(None);
    };
    let mut when = Vec::new();
    let mut assert = Vec::new();
    let mut retract = Vec::new();
    for form in body {
        let written = form
            .operand()
            .and_then(|operand| match operand.items.as_slice() {
                [fact] if operand.terms.is_empty() => Some(fact.clone()),
                _ => None,
            });
        match (form.applies(), written) {
            (Some("assert"), Some(fact)) => assert.push(fact),
            (Some("retract"), Some(fact)) => retract.push(fact),
            (Some("assert" | "retract"), None) => return Err(miswritten(form)),
            (Some("assert*" | "retract*"), _) => {
                if let Some(error) = crate::phase::core::unwritten(form) {
                    return Err(error);
                }
            }
            _ => when.push(form.clone()),
        }
    }
    if assert.is_empty() && retract.is_empty() {
        return Ok(None);
    }
    let named = |name: &str| Syntax::Reference(name.to_string());
    Ok(Some(Syntax::Map(vec![
        (named("on"), on.clone()),
        (named("when"), Syntax::Tuple(when)),
        (named("assert"), Syntax::Tuple(assert)),
        (named("retract"), Syntax::Tuple(retract)),
    ])))
}

/// The refusal of `form`, an `(assert …)` or `(retract …)` in an effect's
/// body that is not one fact: `:in` written after the fact, which goes
/// inside it, or no fact or several, where each is written in its own.
fn miswritten(form: &Syntax) -> Error {
    let word = form.applies().unwrap_or("assert");
    let placed = form.operand().is_some_and(|operand| {
        operand
            .items
            .iter()
            .any(|item| item.as_label() == Some("in"))
    });
    Error::Refused(match placed {
        true => format!(
            "{form} names its layer after the fact: `:in` goes inside the fact, `({word} \
             (?todo :todo/status ?next :in :session))`"
        ),
        false => format!(
            "{form} is no one fact: an effect writes one fact a `({word} …)`, so write each \
             in its own"
        ),
    })
}

/// Where among `premises` the one `=` that binds `variable` to a list
/// written out is, `(?html = [:ul …])`; `None` where none does. A second
/// `=` binding it to anything but a variable, where either is a list,
/// is refused, [`Error::BoundTwice`], said at the second by its index:
/// a field holds one value. `(?h = ?g)` binds `?g` to the list, and is
/// no second binding. The same for a concept and for the view a display
/// macro expands to one.
pub(crate) fn bound_at(
    variable: &str,
    premises: &[Syntax],
) -> Result<Option<usize>, (usize, Error)> {
    let found: Vec<(usize, &Syntax, &Syntax)> = premises
        .iter()
        .enumerate()
        .filter_map(|(at, premise)| match formula_parts(premise) {
            Some((Syntax::Variable(left), "=", right))
                if left == variable && !matches!(right, Syntax::Variable(_)) =>
            {
                Some((at, premise, right))
            }
            _ => None,
        })
        .collect();
    match found.as_slice() {
        [(at, _, Syntax::Tuple(_))] => Ok(Some(*at)),
        [(_, first, _), (at, second, _), ..]
            if found
                .iter()
                .any(|(_, _, right)| matches!(right, Syntax::Tuple(_))) =>
        {
            Err((
                *at,
                Error::BoundTwice(variable.to_string(), first.to_string(), second.to_string()),
            ))
        }
        _ => Ok(None),
    }
}

/// Burn what putting `list` where `variable` is written in `tree` makes
/// ([`crate::pattern::burn`]): `tree` copied, and `list` copied for each
/// place `variable` is written in it. `false` where the fuel ran out.
fn burn_put(tree: &Syntax, variable: &str, list: &Syntax) -> bool {
    crate::pattern::burn_with(|most| {
        let copy = crate::pattern::copy_upto(tree, most);
        if copy > most {
            return copy;
        }
        let mut places = 0;
        let mut open = vec![tree];
        while let Some(tree) = open.pop() {
            match tree {
                Syntax::Variable(name) => places += usize::from(name == variable),
                Syntax::Application(operator, operand) => {
                    open.push(operator);
                    open.extend(operand.items.iter());
                    open.extend(operand.terms.values());
                }
                Syntax::Tuple(items) => open.extend(items.iter()),
                Syntax::Map(entries) => {
                    for (key, value) in entries {
                        open.push(key);
                        open.push(value);
                    }
                }
                _ => {}
            }
        }
        if places == 0 {
            return copy;
        }
        let each = crate::pattern::copy_upto(list, most);
        copy.saturating_add(places.saturating_mul(each))
    })
}

/// Whether `variable` is written anywhere in `tree`.
fn mentions(tree: &Syntax, variable: &str) -> bool {
    match tree {
        Syntax::Variable(name) => name == variable,
        Syntax::Application(operator, operand) => {
            mentions(operator, variable)
                || operand
                    .items
                    .iter()
                    .chain(operand.terms.values())
                    .any(|part| mentions(part, variable))
        }
        Syntax::Tuple(items) => items.iter().any(|item| mentions(item, variable)),
        Syntax::Map(entries) => entries
            .iter()
            .any(|(key, value)| mentions(key, variable) || mentions(value, variable)),
        _ => false,
    }
}

/// `premise` with `list`, what `binding` binds `variable` to, put where
/// `variable` is written: in a fact's value, `(?p :app/cached [:h1
/// ?t])`; in an `=`, the other side bound to the list, `(?g = [:h1 ?t])`
/// of `(?h = ?g)` or `(?g = ?h)`, or the list put inside it; and in each
/// premise of an `unless` or an `option`. Anywhere else, a fact's subject
/// or relation, a formula's input or output, the premise would read a
/// variable nothing binds: refused, [`Error::Unsubstituted`].
fn put(premise: &Syntax, variable: &str, list: &Syntax, binding: &Syntax) -> Result<Syntax, Error> {
    if !mentions(premise, variable) {
        return Ok(premise.clone());
    }
    let given = BTreeMap::from([(variable.to_string(), list.clone())]);
    let filled = |tree: &Syntax| crate::view::shape::filled(tree, &given);
    let is = |tree: &Syntax| matches!(tree, Syntax::Variable(name) if name == variable);
    if let Some((left, "=", right)) = formula_parts(premise) {
        // `(?h = ?t)` where the list holds `?t`, `[:h1 ?t]`, would bind
        // `?t` to a list holding itself, which no value is: the field is
        // bound a second time, to what its list can never be.
        let other = match (left, right) {
            (other, side) | (side, other) if is(side) && !is(other) => Some(other),
            _ => None,
        };
        if let Some(Syntax::Variable(name)) = other
            && mentions(list, name)
        {
            return Err(Error::BoundTwice(
                variable.to_string(),
                binding.to_string(),
                premise.to_string(),
            ));
        }
        match (left, right) {
            (left, other @ Syntax::Variable(_)) if is(left) && !is(other) => {
                return Ok(apply_parts(other.clone(), "=", list.clone()));
            }
            (other @ Syntax::Variable(_), right) if is(right) && !is(other) => {
                return Ok(apply_parts(other.clone(), "=", list.clone()));
            }
            (left, right) if !mentions(left, variable) => {
                return Ok(apply_parts(left.clone(), "=", filled(right)));
            }
            _ => {}
        }
    }
    let refused = || {
        Error::Unsubstituted(
            variable.to_string(),
            binding.to_string(),
            premise.to_string(),
        )
    };
    if formula_parts(premise).is_some() {
        return Err(refused());
    }
    if let Some((subject, relation, _)) = fact_parts(premise) {
        if subject.is_some_and(|subject| mentions(subject, variable))
            || mentions(relation, variable)
        {
            return Err(refused());
        }
        return Ok(filled(premise));
    }
    if let (Some("unless" | "option"), Syntax::Application(operator, operand)) =
        (premise.applies(), premise)
    {
        return Ok(Syntax::Application(
            operator.clone(),
            crate::syntax::Parameters {
                items: operand
                    .items
                    .iter()
                    .map(|inner| put(inner, variable, list, binding))
                    .collect::<Result<_, _>>()?,
                terms: operand.terms.clone(),
            },
        ));
    }
    Err(refused())
}

/// `syntax/max-field`: a concept's head record with a field written
/// `(max ?rank)` (`design/notation-integration.md`, A3), split into
/// what the election takes: the rank variable, the record with the field
/// written as that variable, and the two attributes its candidates are
/// kept under, derived from the relation's name so that every definition
/// of the relation shares them.
///
/// ```clj
/// ({:relation :todo/visible-title
///   :record   {:rank (max ?rank) :layer ?layer :title ?title}}
///  syntax/max-field
///  [?rank {:rank ?rank :layer ?layer :title ?title} :‹ranks› :‹records›])
/// ```
///
/// A record with no such field gives nothing, and the concept expands as
/// any other. One with two is refused: which of two maxima orders the
/// records is not said. So is a `max` of anything but one variable.
fn max_field(input: &Syntax) -> Result<Option<Syntax>, Error> {
    elected_field(input, "max")
}

/// `syntax/min-field`: as [`max_field`], a field written `(min ?rank)`,
/// the record of the least rank elected.
fn min_field(input: &Syntax) -> Result<Option<Syntax>, Error> {
    elected_field(input, "min")
}

/// The name the candidates of a record elected by `elector` are kept under
/// beside the relation's: the least and the greatest apart.
pub(crate) fn election(elector: &str) -> Option<&'static str> {
    match elector {
        "max" => Some("record election"),
        "min" => Some("record election by least"),
        _ => None,
    }
}

/// The field of `input`'s head record that elects its record by
/// `elector`, `max` or `min`, split as [`max_field`] says; nothing where
/// the record elects by no field or by the other elector. Two electing
/// fields, of either elector, are refused: which orders the records is
/// not said.
fn elected_field(input: &Syntax, elector: &str) -> Result<Option<Syntax>, Error> {
    let Some(Syntax::Map(fields)) = part(input, "record") else {
        return Ok(None);
    };
    let electing = |value: &Syntax| matches!(value.applies(), Some("max" | "min"));
    let mut rank: Option<(Syntax, Syntax, String)> = None;
    let mut record = fields.clone();
    for (key, value) in &mut record {
        if !electing(value) {
            continue;
        }
        let by = value.applies().unwrap_or_default().to_string();
        let Some(variable @ Syntax::Variable(_)) = super::super::wrapped(value, &by) else {
            return Err(Error::Refused(format!(
                ":{name} {value} elects by something other than one variable: a field elects \
                 its record as `:{name} ({by} ?rank)`",
                name = member(key).unwrap_or_default()
            )));
        };
        let variable = variable.clone();
        if let Some((first, _, _)) = &rank {
            return Err(Error::Refused(format!(
                ":{} and :{} both elect: a record is elected by one field, `(max ?rank)` or \
                 `(min ?rank)`, and which of the two orders the records is not said",
                member(first).unwrap_or_default(),
                member(key).unwrap_or_default()
            )));
        }
        rank = Some((key.clone(), variable.clone(), by));
        *value = variable;
    }
    let Some((_, rank, by)) = rank else {
        return Ok(None);
    };
    if by != elector {
        return Ok(None);
    }
    let name = part(input, "relation")
        .and_then(Syntax::as_label)
        .ok_or_else(|| {
            Error::Refused("a record elected by a field is of a named relation".into())
        })?;
    // The least and the greatest are kept apart, so two definitions of
    // one relation electing by each add to no one set.
    let Some(election) = election(elector) else {
        return Ok(None);
    };
    let domain = crate::syntax::derived(election, name)?;
    Ok(Some(Syntax::Tuple(vec![
        rank,
        Syntax::Map(record),
        super::super::keyword(&format!("{domain}/rank")),
        super::super::keyword(&format!("{domain}/record")),
    ])))
}
