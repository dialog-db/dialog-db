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
//! | `syntax/markup` | a concept whose head binds its `:html` field to markup an `=` among its premises writes, as the concept whose head holds the markup ([`markup`]) |
//! | `syntax/min-field` | as `syntax/max-field`, a field `(min ?rank)` ([`min_field`]) |
//! | `syntax/max-field` | a concept's head record that elects by a field, `{:rank (max ?rank) …}`: the rank variable, the record, and the attributes the election keeps its candidates under ([`max_field`]) |
//!
//! A pattern takes a form apart where its shape says where each part
//! is. Which field of a head record elects, and which premise binds a
//! head's markup, no shape says, so it is worked out here.

use crate::Error;
use crate::syntax::Syntax;

use super::super::member;

/// The formulas a rule about syntax may name.
pub(crate) const FORMULAS: [&str; 3] = [MARKUP, MAX_FIELD, MIN_FIELD];

/// The formula that puts the markup a concept's premise binds to a
/// field of its head in the head (`prelude.clj`, `:markup`).
const MARKUP: &str = "syntax/markup";

/// The formula that splits a head record electing by a field
/// (`prelude.clj`, `:max-field`).
const MAX_FIELD: &str = "syntax/max-field";

/// The formula that splits a head record electing by its least field
/// (`prelude.clj`, `:min-field`).
const MIN_FIELD: &str = "syntax/min-field";

/// The formula `name` worked out over `input`: what it gives, `None`
/// where it gives nothing.
pub(crate) fn evaluate(name: &str, input: &Syntax) -> Result<Option<Syntax>, Error> {
    match name {
        MARKUP => markup(input),
        MAX_FIELD => max_field(input),
        MIN_FIELD => min_field(input),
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

/// `syntax/markup`: a concept whose head's record binds `:html` to a
/// variable an `=` among its premises binds to markup, `(?view = [:ul
/// ... #{[:li ?title]}])` or `(?view = [:h1 ?name])`, as the concept
/// whose head holds the markup, its spreads of rows read as the repeats
/// a shape reads (`crate::view::shape::spread`), and the premises but
/// that one. The field bound to markup twice is refused,
/// [`Error::MarkupTwice`] (`super::super::view::markup_at`). A concept
/// so written, by hand or by a display macro, is one concept.
///
/// ```clj
/// ({:head (?list :list/view {:html ?view})
///   :body [(?list :list/item* ?todo)
///          (?todo :todo/title ?title)
///          (?view = [:ul ... #{[:li ?title]}])]}
///  syntax/markup
///  {:head (?list :list/view {:html [:ul ... #{[:li ?title]}]})
///   :body [(?list :list/item* ?todo) (?todo :todo/title ?title)]})
/// ```
///
/// A head with no such field, or whose markup is in it, gives nothing.
fn markup(input: &Syntax) -> Result<Option<Syntax>, Error> {
    let (Some(Syntax::Application(subject, parts)), Some(Syntax::Tuple(body))) =
        (part(input, "head"), part(input, "body"))
    else {
        return Ok(None);
    };
    let [relation, value] = parts.items.as_slice() else {
        return Ok(None);
    };
    if !parts.terms.is_empty() || relation.as_label().is_none() {
        return Ok(None);
    }
    let Some(at) = super::super::view::markup_at(value, body).map_err(|(_, error)| error)? else {
        return Ok(None);
    };
    let Some((Syntax::Variable(html), _, markup)) = super::super::formula_parts(&body[at]) else {
        return Ok(None);
    };
    let markup = crate::view::shape::spread::collapsed(markup).map_err(Error::from)?;
    let Syntax::Map(entries) = value else {
        return Ok(None);
    };
    let value = Syntax::Map(
        entries
            .iter()
            .map(|(key, entry)| match entry {
                Syntax::Variable(name) if name == html => (key.clone(), markup.clone()),
                _ => (key.clone(), entry.clone()),
            })
            .collect(),
    );
    let head = Syntax::Application(
        subject.clone(),
        crate::syntax::Parameters {
            items: vec![relation.clone(), value],
            terms: Default::default(),
        },
    );
    let rest = body
        .iter()
        .enumerate()
        .filter(|(index, _)| *index != at)
        .map(|(_, premise)| premise.clone())
        .collect();
    let named = |name: &str| Syntax::Reference(name.to_string());
    Ok(Some(Syntax::Map(vec![
        (named("head"), head),
        (named("body"), Syntax::Tuple(rest)),
    ])))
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
    let election = match elector {
        "max" => "record election",
        _ => "record election by least",
    };
    let domain = crate::syntax::derived(election, name)?;
    Ok(Some(Syntax::Tuple(vec![
        rank,
        Syntax::Map(record),
        super::super::keyword(&format!("{domain}/rank")),
        super::super::keyword(&format!("{domain}/record")),
    ])))
}
