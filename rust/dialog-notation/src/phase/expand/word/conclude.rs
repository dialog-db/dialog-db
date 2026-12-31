//! `rule` with a `deduce`: a relation derived while its premises hold, `(rule
//! (deduce (?item :grocery/item {:name ?name})) (?item :grocery/name ?name))`.
//!
//! Two steps, each a form of its own that the next is taken of:
//!
//! | step | takes | gives |
//! |---|---|---|
//! | `bound` | a head whose field is a variable an `=` among the premises binds to a list written out | the rule whose head holds the list ([`bound`]) |
//! | `deduce` | any other | its `deduce`, and the claim of a relation written in full. Where a field of the head is `(max ?rank)` or `(min ?rank)`, the `deduce` picks the whole record by it, `(max {:rank ?rank …} :by ?rank)` ([`Election`]) |

use std::collections::BTreeMap;

use crate::Error;
use crate::phase::claim::attribute_shape;
use crate::syntax::{Parameters, Syntax, WHILE};

use super::super::super::{
    apply, apply_parts, fact_parts, formula_parts, keyword, member, members, wrapped,
};
use super::{Made, Parts, Refused, core, is_fact, parts, refused, set, unnamed, written, wrong};

/// What the step that concludes a relation is called, by which a form that
/// declares what it concludes is known from one that writes.
pub(crate) const STEP: &str = "deduce";

/// `(rule (deduce (?subject ?relation ?value)) :key value… premise…)`, one step.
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
    if let Some(heads) = members(head).filter(|_| is_fact(head)) {
        return several(form, &heads, &attributes, body);
    }
    if let Some((subject, relation, value, layer)) = derived(head) {
        unnamed(form, operand)?;
        let bound = bound(&[head], body).map_err(|error| refused(form, error))?;
        if let Some((heads, premises)) = bound {
            let items = heads.into_iter().chain(written(&attributes));
            return Ok(Made::one("bound", rule(items.chain(premises).collect())));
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
            return Ok(Some(Made { step: STEP, forms }));
        }
    }
    match is_fact(head) {
        true => Err(wrong(
            head,
            "is no fact a rule concludes: that is a subject and, for each relation, the relation \
             and its value, `(?t :todo/card {:title ?x})`",
        )),
        false => Ok(None),
    }
}

/// One step of a rule that concludes each of `heads`: the one `deduce` that
/// asserts them all, named for the relation of each, and the claims of those
/// written in full. A list an `=` binds is put into each of them first
/// ([`bound`]).
fn several(
    form: &Syntax,
    heads: &[&Syntax],
    attributes: &[(&Syntax, &Syntax)],
    body: &[Syntax],
) -> Result<Option<Made>, Refused> {
    if let Some((heads, premises)) = bound(heads, body).map_err(|error| refused(form, error))? {
        let items = std::iter::once(set(heads)).chain(written(attributes));
        return Ok(Made::one("bound", rule(items.chain(premises).collect())));
    }
    let mut claims = Vec::new();
    let mut concluded = Vec::new();
    let mut names = Vec::new();
    let one = |head: &Syntax| {
        let items = std::iter::once(head.clone()).chain(written(attributes));
        rule(items.chain(body.iter().cloned()).collect())
    };
    for head in heads {
        let Some(made) = expand(&one(head), "")? else {
            return Ok(None);
        };
        for made in made.forms {
            let fields = match made.operand().map(|operand| &operand.terms) {
                Some(fields) if made.applies() == Some("deduce") => fields,
                _ => {
                    claims.push(made);
                    continue;
                }
            };
            let facts = fields.get("assert").and_then(members);
            concluded.extend(facts.into_iter().flatten().cloned());
            names.extend(fields.get("name").cloned());
        }
    }
    let concluded = set(concluded);
    let name = match members(&concluded).map_or(0, |facts| facts.len()) {
        1 => names.swap_remove(0),
        _ => set(names),
    };
    let rule = core(
        form,
        "deduce",
        vec![
            ("when", set(body.to_vec())),
            ("assert", concluded),
            ("name", name),
        ],
        attributes,
    )?;
    let mut forms = claims;
    forms.push(rule);
    Ok(Some(Made { step: STEP, forms }))
}

/// The rule of `items`, a head, its attributes and its premises.
pub(crate) fn rule(items: Vec<Syntax>) -> Syntax {
    apply(WHILE, items)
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

/// `(concept relation :the relation :as value)`.
fn claim(relation: &Syntax, value: &Syntax) -> Syntax {
    let the = match relation.as_label() {
        Some(attribute) => Syntax::Reference(attribute.to_string()),
        None => relation.clone(),
    };
    let items = vec![
        relation.clone(),
        keyword("the"),
        the,
        keyword("as"),
        value.clone(),
    ];
    apply("concept", items)
}

/// The heads of a rule, and its premises.
type HeadsAndPremises = (Vec<Syntax>, Vec<Syntax>);

/// What a rule one of whose `heads` holds a record with a field that is a
/// variable one `=` among its premises binds to a list written out, `(?view = [:ul ...
/// (distinct [:li ?title])])`, is with the list in every head: each head's value,
/// the spreads of rows in the list read as the repeats a shape reads
/// (`crate::view::shape::spread`), and the premises but that one, each
/// with the list put where the variable is written ([`put`]). Whatever
/// the field is named: nothing here knows a display.
///
/// ```clj
/// (rule (deduce (?list :list/view {:html ?view}))
///   (?list :list/item* ?todo)
///   (?todo :todo/title ?title)
///   (?view = [:ul ... (distinct [:li ?title])]))
///
/// (rule (deduce (?list :list/view {:html [:ul ... (distinct [:li ?title])]}))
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
fn bound(heads: &[&Syntax], premises: &[Syntax]) -> Result<Option<HeadsAndPremises>, Error> {
    let mut variables: Vec<&str> = Vec::new();
    for head in heads {
        let Some((_, relation, Syntax::Map(entries), _)) = derived(head) else {
            continue;
        };
        if relation.as_label().is_none() {
            continue;
        }
        for (_, entry) in entries {
            if let Syntax::Variable(name) = entry
                && !variables.contains(&name.as_str())
            {
                variables.push(name);
            }
        }
    }
    let mut made: Option<(Vec<Syntax>, Vec<Syntax>)> = None;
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
        let given = BTreeMap::from([(variable.to_string(), list.clone())]);
        let held = match &made {
            Some((heads, _)) => heads.clone(),
            None => heads.iter().map(|head| (*head).clone()).collect(),
        };
        let filled = held
            .into_iter()
            .map(|head| match derived(&head) {
                Some((subject, ..)) if mentions(subject, variable) => Err(Error::Unsubstituted(
                    variable.to_string(),
                    binding.to_string(),
                    head.to_string(),
                )),
                Some((subject, relation, value, layer)) => {
                    let value = crate::view::shape::filled(value, &given);
                    Ok(fact(subject, relation, value, layer))
                }
                None => Ok(head),
            })
            .collect::<Result<Vec<_>, _>>()?;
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
