//! `assert` with premises: a relation derived while they hold, `(assert
//! (?item :grocery/item {:name ?name}) (?item :grocery/name ?name))`. The
//! older word for it, `concept`, is the same rule.
//!
//! Two steps, each a form of its own that the next is taken of:
//!
//! | step | takes | gives |
//! |---|---|---|
//! | `bound` | a head whose field is a variable an `=` among the premises binds to a list written out | the rule whose head holds the list ([`bound`]) |
//! | `assert` | any other | its `deduce`, and the claim of a relation written in full. Where a field of the head is `(max ?rank)` or `(min ?rank)`, the `deduce` picks the whole record by it, `(max {:rank ?rank …} :by ?rank)` ([`Election`]) |

use std::collections::BTreeMap;

use crate::Error;
use crate::phase::claim::attribute_shape;
use crate::syntax::{CONCEPT, Parameters, Syntax};

use super::super::super::{
    apply, apply_parts, fact_parts, formula_parts, keyword, member, wrapped,
};
use super::{Made, Parts, Refused, core, is_fact, parts, refused, set, unnamed, written, wrong};

/// `(assert (?subject ?relation ?value) :key value… premise…)`, one step.
///
/// A relation written in full, a dotted domain and a name, is its own
/// attribute, and the rule declares the claim of it beside the rule, its
/// value the head's. An unstarred relation holds one value a subject: its
/// claim is of cardinality one, so a read elects one whole candidate across
/// every match of every definition (`design/notation-integration.md`, A1). A
/// starred relation is many.
///
/// A short name, `:grocery/item`, derives into the claim of that name
/// declared for it, and is refused where none is
/// ([`Error::ClaimlessConcept`](crate::Error::ClaimlessConcept)). A view's
/// infers its own, its record typed by its premises (`document.rs`).
///
/// A head may name the layer it concludes in, `:in :session` or `:in
/// ?layer`, as a `deduce`'s may (#1848). A head that is any other fact is
/// refused.
pub(super) fn expand(form: &Syntax, _tag: &str) -> Result<Option<Made>, Refused> {
    let Some(operand) = form.operand() else {
        return Ok(None);
    };
    let Some(Parts {
        head,
        attributes,
        body,
    }) = parts(operand)
    else {
        return Ok(None);
    };
    if let Some((subject, relation, value, layer)) = derived(head) {
        unnamed(form, operand)?;
        let bound = bound(subject, relation, value, body).map_err(|error| refused(form, error))?;
        if let Some((value, premises)) = bound {
            let head = fact(subject, relation, value, layer);
            let items = std::iter::once(head)
                .chain(written(&attributes))
                .chain(premises)
                .collect();
            return Ok(Made::one("bound", rule(items)));
        }
        if let Some(name) = relation.as_label() {
            let election = Election::of(value).map_err(|error| refused(form, error))?;
            let (claimed, concluded) = match election {
                Some(election) => {
                    let by = [keyword("by"), election.rank];
                    let picked = std::iter::once(election.record.clone()).chain(by).collect();
                    let fold = apply(election.by.word(), picked);
                    (election.record, fold)
                }
                None => (value.clone(), value.clone()),
            };
            let rule = core(
                form,
                "deduce",
                vec![
                    ("when", set(body.to_vec())),
                    (
                        "assert",
                        set(vec![fact(subject, relation, concluded, layer)]),
                    ),
                    ("name", relation.clone()),
                ],
                &attributes,
            )?;
            let mut forms = Vec::new();
            if attribute_shape(name) {
                forms.push(claim(relation, &claimed));
            }
            forms.push(rule);
            return Ok(Some(Made {
                step: "assert",
                forms,
            }));
        }
    }
    match is_fact(head) {
        true => Err(wrong(
            head,
            "is no head of a rule written with `assert`: it is one relation of one subject, `(?t :todo/card {:title \
             ?x})`",
        )),
        false => Ok(None),
    }
}

/// The rule of `items`, a head, its attributes and its premises: `(assert
/// HEAD premise…)`, or under the older word where there is no premise, since
/// an `assert` of a head alone is a write.
pub(crate) fn rule(items: Vec<Syntax>) -> Syntax {
    let items = Parameters {
        items,
        ..Default::default()
    };
    let word = match items.premised() {
        true => "assert",
        false => CONCEPT,
    };
    apply(word, items.items)
}

/// The subject, the relation and the value of `head`, written as one fact
/// of one subject, and the layer it says it is in, `:in ?layer`.
fn derived(head: &Syntax) -> Option<(&Syntax, &Syntax, &Syntax, Option<&Syntax>)> {
    match head {
        Syntax::Application(subject, operand) if operand.terms.is_empty() => {
            match operand.items.as_slice() {
                [relation, value] => Some((subject, relation, value, None)),
                [relation, value, key, layer] if key.as_label() == Some("in") => {
                    Some((subject, relation, value, Some(layer)))
                }
                _ => None,
            }
        }
        _ => None,
    }
}

/// `(subject relation value)`, `:in layer` where one is given.
fn fact(subject: &Syntax, relation: &Syntax, value: Syntax, layer: Option<&Syntax>) -> Syntax {
    let mut items = vec![relation.clone(), value];
    if let Some(layer) = layer {
        items.extend([keyword("in"), layer.clone()]);
    }
    Syntax::Application(
        Box::new(subject.clone()),
        Parameters {
            items,
            terms: Default::default(),
        },
    )
}

/// `(claim (relation value) {:the relation :cardinality :one})`.
fn claim(relation: &Syntax, value: &Syntax) -> Syntax {
    let claimed = crate::pattern::called(Syntax::Application(
        Box::new(relation.clone()),
        Parameters {
            items: vec![value.clone()],
            terms: Default::default(),
        },
    ));
    let attributes = Syntax::Map(vec![
        (reference("the"), relation.clone()),
        (reference("cardinality"), keyword("one")),
    ]);
    apply("claim", vec![claimed, attributes])
}

fn reference(name: &str) -> Syntax {
    Syntax::Reference(name.to_string())
}

/// What a concept whose head's record holds a field that is a variable one
/// `=` among its premises binds to a list written out, `(?view = [:ul ...
/// #{[:li ?title]}])`, is with the list in its head: the head's value,
/// the spreads of rows in the list read as the repeats a shape reads
/// (`crate::view::shape::spread`), and the premises but that one, each
/// with the list put where the variable is written ([`put`]). Whatever
/// the field is named: nothing here knows a display.
///
/// ```clj
/// (assert (?list :list/view {:html ?view})
///   (?list :list/item* ?todo)
///   (?todo :todo/title ?title)
///   (?view = [:ul ... #{[:li ?title]}]))
///
/// (assert (?list :list/view {:html [:ul ... #{[:li ?title]}]})
///   (?list :list/item* ?todo)
///   (?todo :todo/title ?title))
/// ```
///
/// The concept answers what it answers with the premise kept: a premise
/// that reads the variable reads the list, `(?p :app/cached ?view)` the
/// fact whose value is the list. The field bound twice, one of them to a
/// list, is refused, [`Error::BoundTwice`] ([`bound_at`]); a premise
/// reading the variable where the list cannot be put,
/// [`Error::Unsubstituted`]. `None` where the head has no such field.
fn bound(
    subject: &Syntax,
    relation: &Syntax,
    value: &Syntax,
    premises: &[Syntax],
) -> Result<Option<(Syntax, Vec<Syntax>)>, Error> {
    let Syntax::Map(entries) = value else {
        return Ok(None);
    };
    if relation.as_label().is_none() {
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
    let mut made: Option<(Syntax, Vec<Syntax>)> = None;
    for variable in variables {
        let premises = made.as_ref().map_or(premises, |(_, premises)| premises);
        let Some(at) = bound_at(variable, premises).map_err(|(_, error)| error)? else {
            continue;
        };
        let binding = &premises[at];
        let Some((_, _, list)) = formula_parts(binding) else {
            continue;
        };
        let list = crate::view::shape::spread::collapsed(list).map_err(Error::from)?;
        if mentions(subject, variable) {
            return Err(Error::Unsubstituted(
                variable.to_string(),
                binding.to_string(),
                fact(subject, relation, value.clone(), None).to_string(),
            ));
        }
        let given = BTreeMap::from([(variable.to_string(), list.clone())]);
        let held = made.as_ref().map_or(value, |(value, _)| value);
        let filled = crate::view::shape::filled(held, &given);
        let rest = premises
            .iter()
            .enumerate()
            .filter(|(other, _)| *other != at)
            .map(|(_, premise)| put(premise, variable, &list, binding))
            .collect::<Result<Vec<_>, _>>()?;
        made = Some((filled, rest));
    }
    Ok(made)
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

/// What elects one record of a subject among the candidates a concept's
/// matches are.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Elector {
    /// `(max ?rank)`: the candidate of the greatest rank.
    Max,
    /// `(min ?rank)`: the candidate of the least.
    Min,
}

impl Elector {
    /// The elector `value`, a field of a head's record, is written with.
    fn of(value: &Syntax) -> Option<Elector> {
        match value.applies() {
            Some("max") => Some(Elector::Max),
            Some("min") => Some(Elector::Min),
            _ => None,
        }
    }

    fn word(self) -> &'static str {
        match self {
            Elector::Max => "max",
            Elector::Min => "min",
        }
    }
}

/// The attribute a head of the relation `name` that elects a field keeps the
/// ranks of its candidates under, and the one it keeps their records under.
/// Of each elector, since a relation's definitions may use both.
pub(crate) fn candidates(name: &str) -> impl Iterator<Item = (String, String)> {
    [Elector::Max, Elector::Min].into_iter().filter_map(|by| {
        let domain = crate::syntax::derived(by.domain(), name).ok()?;
        Some((format!("{domain}/rank"), format!("{domain}/record")))
    })
}

/// A concept whose head's record has a field written `(max ?rank)` or
/// `(min ?rank)`: it elects one whole record a subject
/// (`design/notation-integration.md`, A3).
struct Election {
    by: Elector,
    /// The variable of the field.
    rank: Syntax,
    /// The record, the field written as that variable.
    record: Syntax,
}

impl Election {
    /// The election the head's record `value` of the relation `name` says,
    /// `None` where no field elects. Two electing fields are refused, since
    /// which of them orders the records is not said, and so is an elector of
    /// anything but one variable.
    fn of(value: &Syntax) -> Result<Option<Election>, Error> {
        let Syntax::Map(fields) = value else {
            return Ok(None);
        };
        let mut found: Option<(Elector, Syntax, &Syntax)> = None;
        let mut record = fields.clone();
        for ((key, value), (_, held)) in fields.iter().zip(&mut record) {
            let Some(by) = Elector::of(value) else {
                continue;
            };
            let Some(variable @ Syntax::Variable(_)) = wrapped(value, by.word()) else {
                return Err(Error::Refused(format!(
                    ":{name} {value} elects by something other than one variable: a field elects \
                     its record as `:{name} ({by} ?rank)`",
                    name = member(key).unwrap_or_default(),
                    by = by.word()
                )));
            };
            if let Some((_, _, first)) = found {
                return Err(Error::Refused(format!(
                    ":{} and :{} both elect: a record is elected by one field, `(max ?rank)` or \
                     `(min ?rank)`, and which of the two orders the records is not said",
                    member(first).unwrap_or_default(),
                    member(key).unwrap_or_default()
                )));
            }
            *held = variable.clone();
            found = Some((by, variable.clone(), key));
        }
        let Some((by, rank, _)) = found else {
            return Ok(None);
        };
        Ok(Some(Election {
            by,
            rank,
            record: Syntax::Map(record),
        }))
    }
}
