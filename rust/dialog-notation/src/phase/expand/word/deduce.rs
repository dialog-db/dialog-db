//! `deduce`, a rule written as a map, `(deduce {:when #{premise…} :assert
//! #{fact…}})`. Written with its head first, and as `deduce*` of several
//! heads, it is refused with the form that says the same
//! ([#1625](https://github.com/dialog-db/dialog-db/issues/1625)).

use crate::Error;
#[cfg(feature = "repository")]
use crate::phase::{apply, member_key};
use crate::phase::{fact_parts, formula_parts, member};
use crate::syntax::{Parameters, Syntax};

use super::{Made, Parts, Refused, core, is_fact, parts, refused, set, wrong};

/// A `deduce` of a map stands as it is, but for one that says `:the`, which
/// is refused. One with its head first is refused ([`headed`]).
pub(super) fn expand(form: &Syntax, _: &str) -> Result<Option<Made>, Refused> {
    if let Some(the) = relation_said(form) {
        return Err(wrong(
            the,
            "follows `:the`, and a rule written with `assert`, or a view, says `:the` nowhere: its relation is a claim \
             declared for it, or written in full in its head, `(?item :demo.grocery/item {…})`",
        ));
    }
    match headed(form) {
        Some(error) => Err(refused(form, error)),
        None => Ok(None),
    }
}

/// The refusal of `form` where it is a `deduce` with its head first, or a
/// `deduce*`: it shows the same rule written with `assert`, or as a map where
/// `assert` does not say it.
pub(crate) fn headed(form: &Syntax) -> Option<Error> {
    let word = form.applies()?;
    let operand = form.operand()?;
    let Parts {
        head,
        attributes,
        body,
    } = parts(operand)?;
    let (short, heads) = match (word, head) {
        ("deduce", head) if is_fact(head) => ("(deduce HEAD premise…)", vec![head.clone()]),
        ("deduce*", Syntax::Tuple(heads)) => ("(deduce* [HEAD…] premise…)", heads.clone()),
        ("deduce*", head) => ("(deduce* [HEAD…] premise…)", vec![head.clone()]),
        _ => return None,
    };
    let named = attributes
        .iter()
        .any(|(key, _)| key.as_label() == Some("name"));
    let tied = body.iter().any(ties_a_number);
    let one = matches!(heads.as_slice(), [head] if matches!(
        fact_parts(head),
        Some((Some(_), relation, _)) if relation.as_label().is_some()
    ));
    let instead = if one && !named && !tied && !body.is_empty() {
        let rule = Syntax::Application(
            Box::new(Syntax::Reference("assert".into())),
            operand.clone(),
        );
        format!("the same rule is `{rule}`")
    } else {
        let map = core(
            form,
            "deduce",
            vec![("when", set(body.to_vec())), ("assert", set(heads))],
            &attributes,
        );
        match map {
            Ok(rule) if tied => format!(
                "the same rule is `{rule}`, a map, since `assert` puts a number tied by `=` in \
                 the place of its variable"
            ),
            Ok(rule) => format!("the same rule is `{rule}`"),
            Err(why) => why.1.to_string(),
        }
    };
    Some(Error::Retired(format!("`{short}`"), instead))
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
