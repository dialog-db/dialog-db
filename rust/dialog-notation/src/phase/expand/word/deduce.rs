//! `deduce`, a rule written as a map, `(deduce {:when #{premise…} :assert
//! #{fact…}})`. Written with its head first, and as `deduce*` of several
//! heads, it is refused with the form that says the same
//! ([#1625](https://github.com/dialog-db/dialog-db/issues/1625)).

use crate::Error;
use crate::phase::closure::closed_core;
#[cfg(feature = "repository")]
use crate::phase::member_key;
use crate::phase::{apply, fact_parts, formula_parts, member, members};
use crate::syntax::{Parameters, Said, Syntax, WHILE};

use super::{Made, Parts, Refused, core, is_fact, parts, refused, set, written, wrong};

/// A `deduce` of a map stands as it is, but for one that says `:the`, which
/// is refused. One with its head first is refused ([`headed`]).
pub(super) fn expand(form: &Syntax, _: &str) -> Result<Option<Made>, Refused> {
    if let Some(the) = relation_said(form) {
        return Err(wrong(
            the,
            "follows `:the`, and a rule, or a view, says `:the` nowhere: its relation is a concept \
             declared for it, or written in full in its head, `(?item :demo.grocery/item {…})`",
        ));
    }
    match headed(form) {
        Some(error) => Err(refused(form, error)),
        None => Ok(None),
    }
}

/// The refusal of `form` where it is a `deduce` with its head first, or a
/// `deduce*`: it shows the `(rule (deduce HEAD) premise…)`, or a map where
/// that does not say it. A `deduce*` kept each `=` among its premises, and
/// neither of the two does, so one with an `=` the closure takes away is
/// told that the form shown is stored as another rule.
///
/// `form` is without what is said of it, `@name :app/open`, so the refusal
/// says where that goes.
pub(crate) fn headed(form: &Syntax) -> Option<Error> {
    let word = form.applies()?;
    let operand = form.operand()?;
    let Parts {
        head,
        attributes,
        body,
    } = parts(operand)?;
    if let ("deduce", true, [], []) = (word, is_fact(head), attributes.as_slice(), body) {
        return Some(Error::Refused(format!(
            "{form} stands in no rule: what a rule concludes holds while its conditions do, \
             `(rule {form} condition…)`. What always holds is stored, `(assert {head})`"
        )));
    }
    let short = match word {
        "deduce" if is_fact(head) => "(deduce HEAD premise…)",
        "deduce*" => "(deduce {:when #{premise…} :assert #{HEAD…}})",
        _ => return None,
    };
    let heads = match head {
        Syntax::Tuple(heads) => heads.clone(),
        head => match members(head) {
            Some(facts) => facts.into_iter().cloned().collect(),
            None => vec![head.clone()],
        },
    };
    Some(Error::Retired(
        format!("`{short}`"),
        instead(form, word, heads, &attributes, body),
    ))
}

/// [`headed`] of `form`, what a template writes. A variable may stand for the
/// head there, or for its relation.
#[cfg(feature = "repository")]
pub(crate) fn in_template(form: &Syntax) -> Option<Error> {
    if let Some(error) = headed(form) {
        return Some(error);
    }
    let head = match form.operand()?.items.as_slice() {
        // A fact whose relation a variable stands for, `(?t ?relation ?x)`.
        [head @ Syntax::Application(operator, _), ..]
            if !matches!(**operator, Syntax::Reference(_)) =>
        {
            head
        }
        [head @ Syntax::Variable(_), _, ..] => head,
        _ => return None,
    };
    let premised = form.operand().filter(|operand| operand.premised());
    if let (Some("assert"), Some(operand)) = (form.applies(), premised) {
        return Some(crate::rule::premised(operand));
    }
    if form.applies() != Some("deduce") {
        return None;
    }
    Some(Error::Retired(
        "`(deduce HEAD premise…)`".to_string(),
        instead(form, "deduce", vec![head.clone()], &[], &[]),
    ))
}

/// What [`headed`] says is written in place of `form`, a rule of `word`.
fn instead(
    form: &Syntax,
    word: &str,
    heads: Vec<Syntax>,
    attributes: &[(&Syntax, &Syntax)],
    body: &[Syntax],
) -> String {
    // In a template a variable may stand for the heads, and the rule is
    // written only where the template is used.
    if !heads.iter().all(is_fact) {
        return "a rule is `(rule (deduce HEAD) premise…)`, or `(deduce {:when #{premise…} :assert \
                #{fact…}})` where it concludes several facts"
            .to_string();
    }
    let (names, attributes): (Vec<_>, Vec<_>) = attributes
        .iter()
        .copied()
        .partition(|(key, _)| key.as_label() == Some("name"));
    let map = core(
        form,
        "deduce",
        vec![("when", set(body.to_vec())), ("assert", set(heads.clone()))],
        &attributes,
    );
    let map = match map {
        Ok(map) => map,
        Err(why) => return why.1.to_string(),
    };
    let same = match word {
        "deduce*" => match closed_core(&map) {
            Ok(closed) => premises(&closed) == premises(&map),
            Err(errors) => {
                return errors.first().map(ToString::to_string).unwrap_or_default();
            }
        },
        _ => true,
    };
    let tied = body.iter().any(ties_a_number);
    let one = match heads.as_slice() {
        [head] => matches!(
            fact_parts(head),
            Some((Some(_), relation, _)) if relation.as_label().is_some()
        ),
        _ => false,
    };
    let rule = if one && names.is_empty() && !tied && !body.is_empty() {
        let items = heads
            .into_iter()
            .chain(written(&attributes))
            .chain(body.iter().cloned())
            .collect();
        apply(WHILE, items)
    } else if let [(_, name), ..] = names.as_slice() {
        let said = Said {
            key: "name".to_string(),
            values: vec![(*name).clone()],
        };
        Syntax::Said(Box::new(map), vec![said])
    } else {
        map
    };
    let mut told = match same {
        true => format!("the same rule is `{rule}`"),
        false => format!(
            "write `{rule}`, which is stored as another rule, since what `=` ties is put in \
             its place"
        ),
    };
    if tied && one {
        told.push_str(
            ". It is a map, since a `rule` puts a number tied by `=` in the place of its variable",
        );
    }
    if names.is_empty() {
        told.push_str(". An `@name` goes at its end");
    }
    told
}

/// The premises of `rule`, a `deduce` of a map.
fn premises(rule: &Syntax) -> Option<Vec<&Syntax>> {
    let operand = rule.operand()?;
    let when = match operand.items.as_slice() {
        [Syntax::Map(entries)] => entries
            .iter()
            .find(|(key, _)| member(key) == Some("when"))
            .map(|(_, when)| when),
        _ => operand.terms.get("when"),
    };
    members(when?)
}

/// `(deduce {:when #{premise…} :assert #{head}})`, the rule that concludes
/// `head` while `premises` hold.
#[cfg(feature = "repository")]
pub(crate) fn concluding(head: &Syntax, premises: &[Syntax]) -> Syntax {
    let rule = Syntax::Map(vec![
        (member_key("when"), set(premises.to_vec())),
        (member_key("assert"), set(vec![head.clone()])),
    ]);
    crate::pattern::called(apply("deduce", vec![rule]))
}

/// Whether `premise` ties a variable to a number, `(?n = 4)`.
fn ties_a_number(premise: &Syntax) -> bool {
    let number =
        |part: &Syntax| matches!(part, Syntax::Constant(value) if value.data_type().is_number());
    matches!(formula_parts(premise), Some((one, "=", other)) if number(one) || number(other))
}

/// The keyword after `:the` in `form`, a `deduce` of a map.
fn relation_said(form: &Syntax) -> Option<&Syntax> {
    let operand: &Parameters = form.operand()?;
    let the = match operand.items.as_slice() {
        [Syntax::Map(entries)] if operand.terms.is_empty() => entries
            .iter()
            .find(|(key, _)| member(key) == Some("the"))
            .map(|(_, value)| value),
        [] | [_] => operand.terms.get("the"),
        _ => None,
    }?;
    the.as_label().is_some().then_some(the)
}
