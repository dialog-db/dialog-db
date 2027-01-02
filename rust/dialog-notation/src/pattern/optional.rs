//! The mark `(option ?name)` in what a rule about syntax expands to.
//!
//! A pattern lets a form leave a key out by `(option PATTERN)`, and a
//! variable only such a key binds may hold nothing. What the rule asserts
//! says so where it writes the variable, by the same mark:
//!
//! ```clj
//! (rule (deduce (?f :syntax-expansion* `(assert (?p :app/name ?name
//!                                              :app/nick (option ?nick)))))
//!   (?f :syntax-form `(app/person ?p {:name ?name :nick (option ?nick)})))
//! ```
//!
//! Of a form with a nick, `:app/nick` holds it. Of a form without one,
//! `:app/nick` is left out of what is asserted. The mark is read so only of
//! a variable that may hold nothing, and only as the value of a key in what
//! is asserted, or of the fields of another form of an author's,
//! `(app/log ?item {:note (option ?note)})`, where leaving the key out has a
//! meaning. A form whose rules need the key does not fit without it, and is
//! refused where it is used
//! ([`collected::check`](super::collected::check) refuses it elsewhere).
//! `(option ?x)` of any other variable is the notation's own, and stands as
//! it is written.

use dialog_query::definition::syntax::is_dialog_operator;

use super::collected::CollectedError;
use super::{optional_last, rest_of};
use crate::phase;
use crate::select::{empty_set, is_empty_set, is_set};
use crate::syntax::{Parameters, Syntax};

/// What the name of a relation of syntax begins with, as an author writes it:
/// with no slash, as a name of Dialog's is.
pub(crate) const WRITTEN: &str = "syntax-";

/// Whether `relation` is written as a relation of syntax is, `syntax-form`. One
/// with a slash is the driver's own, `syntax-rule/origin`.
pub(crate) fn of_syntax(relation: &str) -> bool {
    relation.starts_with(WRITTEN) && !relation.contains('/')
}

/// Refuse a mark `(option PATTERN)` of `pattern`, what a form is matched by,
/// that stands where a form can leave nothing out: it may be the value of a
/// key, or the last part of a call or of a list whose parts are all written
/// out ([`optional_last`]). Before another part, or beside `...`, which of
/// them a form left out could not be told; a set has no last part.
pub(crate) fn placed(pattern: &Syntax) -> Result<(), CollectedError> {
    fn run(parts: &[Syntax], within: &Syntax) -> Result<(), CollectedError> {
        let (parts, last) = match optional_last(parts) {
            Some((before, held)) => (before, Some(held)),
            None => (parts, None),
        };
        for part in parts {
            walk(rest_of(part).unwrap_or(part), within)?;
        }
        last.map_or(Ok(()), |held| walk(held, within))
    }
    fn walk(node: &Syntax, within: &Syntax) -> Result<(), CollectedError> {
        let node = match phase::quoted_option(node) {
            Some(form) => form,
            None if phase::option(node).is_some() => {
                return Err(CollectedError::NotLast {
                    option: node.to_string().into(),
                    within: within.to_string().into(),
                });
            }
            None => node,
        };
        let key = |value: &Syntax| match phase::quoted_option(value) {
            Some(_) => walk(value, node),
            None => walk(phase::option(value).unwrap_or(value), node),
        };
        match node {
            Syntax::Application(operator, operand) => {
                walk(operator, node)?;
                run(&operand.items, node)?;
                operand.terms.values().try_for_each(key)
            }
            Syntax::Tuple(items) => run(items, node),
            Syntax::Map(entries) if is_set(node) || is_empty_set(node) => entries
                .iter()
                .try_for_each(|(_, member)| walk(rest_of(member).unwrap_or(member), node)),
            Syntax::Map(entries) => entries.iter().try_for_each(|(name, value)| {
                walk(name, node)?;
                key(value)
            }),
            _ => Ok(()),
        }
    }
    walk(pattern, pattern)
}

/// The variable a mark `(option ?name)` names.
pub(crate) fn marked(node: &Syntax) -> Option<&str> {
    match phase::option(node)? {
        Syntax::Variable(name) => Some(name),
        _ => None,
    }
}

/// The relations and values of a fact, `(?p :app/name ?n :app/nick ?k)`,
/// where that is what `node` is.
fn pairs(node: &Syntax) -> Option<Vec<(&str, &Syntax)>> {
    let Syntax::Application(_, operand) = node else {
        return None;
    };
    let fact = node.applies().is_none()
        && operand.terms.is_empty()
        && !operand.items.is_empty()
        && operand.items.len() % 2 == 0;
    if !fact {
        return None;
    }
    operand
        .items
        .chunks(2)
        .map(|pair| Some((pair[0].as_label()?, &pair[1])))
        .collect()
}

/// Where a part of a template stands, which says what a mark means there.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Place {
    /// Among what is asserted: a key left out is a fact not written.
    Asserted,
    /// Among the fields of a form of an author's: a key left out is a
    /// part not given.
    Given,
    /// Anywhere else, a premise among them, where there is nothing to leave
    /// out.
    Other,
}

/// A part of a node: with the key it is the value of, where it is one.
pub(crate) struct Part<'a> {
    /// The key.
    pub key: Option<&'a str>,
    /// The part.
    pub node: &'a Syntax,
    /// Where it stands.
    pub place: Place,
}

/// Whether `node` applies a word that is an author's to give a meaning,
/// `(app/log ...)`.
fn authored(node: &Syntax) -> bool {
    node.applies().is_some_and(|word| !is_dialog_operator(word))
}

/// The parts of `node`, which itself stands at `place`: what `(assert …)`
/// holds is asserted, and what a rule holds under `:assert`; the fields
/// of an author's form are given to it.
pub(crate) fn parts(node: &Syntax, place: Place) -> Vec<Part<'_>> {
    let part = |key, node| Part { key, node, place };
    let keyed_at = |key, node, place| Part {
        key: Some(key),
        node,
        place: match (key, place) {
            ("assert", _) => Place::Asserted,
            (_, Place::Given) => Place::Given,
            ("when" | "unless" | "retract", _) => Place::Other,
            _ => place,
        },
    };
    let keyed = |key, node| keyed_at(key, node, place);
    if let Some(pairs) = pairs(node) {
        // A fact given to a form is a premise of it for all that is known.
        let place = match place {
            Place::Given => Place::Other,
            place => place,
        };
        let part = |key, node| Part { key, node, place };
        let Syntax::Application(operator, _) = node else {
            return Vec::new();
        };
        return std::iter::once(part(None, &**operator))
            .chain(pairs.into_iter().map(|(key, value)| part(Some(key), value)))
            .collect();
    }
    match node {
        Syntax::Application(operator, operand) => {
            let within = match (node.applies(), place) {
                _ if authored(node) => Place::Given,
                (Some("assert"), _) => Place::Asserted,
                (Some("retract" | "unless"), _) | (_, Place::Given) => Place::Other,
                (_, place) => place,
            };
            // Of the parts in order a map alone has keys to leave out: what
            // else is given stands on its own.
            let ordered = |item: &Syntax| match (within, item) {
                (Place::Given, Syntax::Map(_)) if !is_set(item) => Place::Given,
                (Place::Given, _) => place,
                _ => within,
            };
            std::iter::once(part(None, &**operator))
                .chain(operand.items.iter().map(|item| Part {
                    key: None,
                    node: item,
                    place: ordered(item),
                }))
                .chain(
                    operand
                        .terms
                        .iter()
                        .map(|(key, term)| keyed_at(key.as_str(), term, within)),
                )
                .collect()
        }
        Syntax::Tuple(items) => items.iter().map(|item| part(None, item)).collect(),
        Syntax::Map(entries) if is_set(node) || is_empty_set(node) => {
            entries.iter().map(|(_, item)| part(None, item)).collect()
        }
        Syntax::Map(entries) => entries
            .iter()
            .flat_map(|(key, value)| match phase::member(key) {
                Some(key) => vec![keyed(key, value)],
                None => vec![part(None, key), part(None, value)],
            })
            .collect(),
        _ => Vec::new(),
    }
}

/// Whether `conclusion` is what a rule concludes of its form by one of the
/// notation's own relations, whose template may leave a key out.
pub(crate) fn expands(conclusion: &Syntax) -> bool {
    pairs(conclusion)
        .is_some_and(|pairs| matches!(pairs.as_slice(), [(relation, _)] if of_syntax(relation)))
}

/// `template` with its marks read: `there` says of a variable that may
/// hold nothing whether it holds something, and nothing of any other. The
/// key of one that holds something has the variable for its value, and the
/// key of one that holds nothing is left out, with the fact where it was
/// all the fact said.
pub(crate) fn settled(template: &Syntax, there: &dyn Fn(&str) -> Option<bool>) -> Syntax {
    settle(template, there).unwrap_or_else(empty_set)
}

/// The value of a key, `None` where the key is left out.
fn value(node: &Syntax, there: &dyn Fn(&str) -> Option<bool>) -> Option<Syntax> {
    match marked(node).and_then(|name| Some((name, there(name)?))) {
        Some((_, false)) => None,
        Some((name, true)) => Some(Syntax::Variable(name.to_string())),
        None => Some(settled(node, there)),
    }
}

/// [`settled`], `None` for a fact with nothing left to say.
fn settle(node: &Syntax, there: &dyn Fn(&str) -> Option<bool>) -> Option<Syntax> {
    if let Some(pairs) = pairs(node) {
        let Syntax::Application(operator, operand) = node else {
            return None;
        };
        let mut items = Vec::new();
        let mut says = false;
        for ((key, held), written) in pairs.into_iter().zip(operand.items.chunks(2)) {
            if let Some(held) = value(held, there) {
                // A layer says where a fact is kept, and is no fact.
                says |= key != "in";
                items.extend([written[0].clone(), held]);
            }
        }
        return says.then(|| {
            Syntax::Application(
                Box::new(settled(operator, there)),
                Parameters {
                    items,
                    terms: operand.terms.clone(),
                },
            )
        });
    }
    let each = |item: &Syntax| settle(item, there);
    Some(match node {
        Syntax::Application(operator, operand) => {
            let mut items: Vec<Syntax> = operand.items.iter().filter_map(each).collect();
            // `(assert)` is no form.
            if items.is_empty() && !operand.items.is_empty() {
                items.push(empty_set());
            }
            Syntax::Application(
                Box::new(settled(operator, there)),
                Parameters {
                    items,
                    terms: operand
                        .terms
                        .iter()
                        .filter_map(|(key, term)| Some((key.clone(), value(term, there)?)))
                        .collect(),
                },
            )
        }
        Syntax::Tuple(items) => Syntax::Tuple(items.iter().filter_map(each).collect()),
        Syntax::Map(_) if is_empty_set(node) => node.clone(),
        Syntax::Map(entries) if is_set(node) => {
            // Beside another member, an assertion with nothing left to
            // assert is left out itself.
            let mut members: Vec<(Syntax, Syntax)> = entries
                .iter()
                .filter_map(|(key, member)| Some((key.clone(), each(member)?)))
                .collect();
            if members.iter().any(|(_, member)| !asserts_empty(member)) {
                members.retain(|(_, member)| !asserts_empty(member));
            }
            match members.is_empty() {
                true => empty_set(),
                false => Syntax::Map(members),
            }
        }
        Syntax::Map(entries) => Syntax::Map(
            entries
                .iter()
                .filter_map(|(key, held)| Some((settled(key, there), value(held, there)?)))
                .collect(),
        ),
        other => other.clone(),
    })
}

/// Whether `node` is an assertion of nothing, `(assert #{})`.
fn asserts_empty(node: &Syntax) -> bool {
    node.applies() == Some("assert")
        && node
            .operand()
            .is_some_and(|operand| operand.items.iter().any(is_empty_set))
}

/// Whether something in `node` asserts nothing: `(assert #{})`, or a rule
/// whose `:assert` is the empty set.
pub(crate) fn asserts_nothing(node: &Syntax) -> bool {
    asserts_empty(node)
        || parts(node, Place::Other).into_iter().any(|part| {
            (part.key == Some("assert") && is_empty_set(part.node)) || asserts_nothing(part.node)
        })
}
