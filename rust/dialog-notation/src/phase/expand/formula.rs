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
//! | `syntax/view` | a view whose markup repeats a part, `(... X)`, as the view whose head holds its markup ([`view`]) |
//! | `syntax/max-field` | a concept's head record that elects by a field, `{:rank (max ?rank) …}`: the rank variable, the record, and the attributes the election keeps its candidates under ([`max_field`]) |
//!
//! A pattern takes a form apart where its shape says where each part
//! is. Which premise binds a view's markup, and what each handler in it
//! posts, no shape says, so it is worked out here.

use crate::Error;
use crate::syntax::Syntax;

use super::super::member;

/// The formulas a rule about syntax may name.
pub(crate) const FORMULAS: [&str; 2] = [VIEW, MAX_FIELD];

/// The formula that puts the markup of a view that repeats in its head.
const VIEW: &str = "syntax/view";

/// The formula that splits a head record electing by a field
/// (`prelude.clj`, `:max-field`).
const MAX_FIELD: &str = "syntax/max-field";

/// The formula `name` worked out over `input`: what it gives, `None`
/// where it gives nothing.
pub(crate) fn evaluate(name: &str, input: &Syntax) -> Result<Option<Syntax>, Error> {
    match name {
        VIEW => view(input),
        MAX_FIELD => max_field(input),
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
    let Some(Syntax::Map(fields)) = part(input, "record") else {
        return Ok(None);
    };
    let mut rank: Option<(Syntax, Syntax)> = None;
    let mut record = fields.clone();
    for (key, value) in &mut record {
        if value.applies() != Some("max") {
            continue;
        }
        let Some(variable @ Syntax::Variable(_)) = super::super::wrapped(value, "max") else {
            return Err(Error::Refused(format!(
                ":{name} {value} elects by something other than one variable: a field elects \
                 its record as `:{name} (max ?rank)`",
                name = member(key).unwrap_or_default()
            )));
        };
        let variable = variable.clone();
        if let Some((first, _)) = &rank {
            return Err(Error::Refused(format!(
                ":{} and :{} both elect by `max`: a record is elected by one field, and \
                 which of two maxima orders the records is not said",
                member(first).unwrap_or_default(),
                member(key).unwrap_or_default()
            )));
        }
        rank = Some((key.clone(), variable.clone()));
        *value = variable;
    }
    let Some((_, rank)) = rank else {
        return Ok(None);
    };
    let name = part(input, "relation")
        .and_then(Syntax::as_label)
        .ok_or_else(|| {
            Error::Refused("a record elected by a field is of a named relation".into())
        })?;
    let domain = crate::syntax::derived("record election", name)?;
    Ok(Some(Syntax::Tuple(vec![
        rank,
        Syntax::Map(record),
        super::super::keyword(&format!("{domain}/rank")),
        super::super::keyword(&format!("{domain}/record")),
    ])))
}

/// `syntax/view`: a view whose markup repeats a part, `(?view = [:ul
/// (... X)])`, as the view whose head holds its markup, each handler in
/// it the event a page posts (`super::super::view`, `inlined`).
///
/// ```clj
/// ({:head (?list :list/view {:html ?view})
///   :body [(?list :list/item {?position ?todo})
///          (?todo :todo/title ?title)
///          (?view = [:ul (... [:li ?title] key: ?todo by: ?position)])]}
///  syntax/view
///  {:head (?list :list/view {:html [:ul (... [:li ?title] key: ?todo by: ?position)]})
///   :body [(?list :list/item {?position ?todo}) (?todo :todo/title ?title)]})
/// ```
///
/// A view whose markup repeats nothing gives nothing, and expands as it
/// is.
fn view(input: &Syntax) -> Result<Option<Syntax>, Error> {
    let (Some(head), Some(Syntax::Tuple(body))) = (part(input, "head"), part(input, "body")) else {
        return Ok(None);
    };
    let relations = super::super::claim::Relations::new();
    let Some((head, rest)) =
        super::super::view::inlined(head, body, &relations).map_err(|(_, error)| error)?
    else {
        return Ok(None);
    };
    let named = |name: &str| Syntax::Reference(name.to_string());
    Ok(Some(Syntax::Map(vec![
        (named("head"), head),
        (named("body"), Syntax::Tuple(rest)),
    ])))
}
