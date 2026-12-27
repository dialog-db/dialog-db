//! `deduce` written with its head first, and `deduce*` of several heads:
//! short for the core form of a map. Both go with
//! [#1625](https://github.com/dialog-db/dialog-db/issues/1625).

use crate::syntax::Syntax;

use super::{Made, Parts, Refused, core, is_fact, parts, set, unnamed, wrong};

/// `(deduce head :key value… premise…)` as `(deduce {:when #{premise…}
/// :assert #{head} :key value…})`.
///
/// The core form stands as it is, but for one that says `:the`, which is
/// refused.
pub(super) fn expand(form: &Syntax, _: &str) -> Result<Option<Made>, Refused> {
    let Some(operand) = form.operand() else {
        return Ok(None);
    };
    if let Some(the) = relation_said(form) {
        return Err(wrong(
            the,
            "follows `:the`, and a rule written with `assert`, or a view, says `:the` nowhere: its relation is a claim \
             declared for it, or written in full in its head, `(?item :demo.grocery/item {…})`",
        ));
    }
    let Some(Parts {
        head,
        attributes,
        body,
    }) = parts(operand).filter(|parts| is_fact(parts.head))
    else {
        return Ok(None);
    };
    unnamed(form, operand)?;
    let made = core(
        form,
        "deduce",
        vec![
            ("when", set(body.to_vec())),
            ("assert", set(vec![head.clone()])),
        ],
        &attributes,
    )?;
    Ok(Made::one("deduce", made))
}

/// The keyword after `:the` in `form`, a `deduce` of a map.
fn relation_said(form: &Syntax) -> Option<&Syntax> {
    let operand = form.operand()?;
    let the = match operand.items.as_slice() {
        [Syntax::Map(entries)] if operand.terms.is_empty() => entries
            .iter()
            .find(|(key, _)| super::super::super::member(key) == Some("the"))
            .map(|(_, value)| value),
        [] | [_] => operand.terms.get("the"),
        _ => None,
    }?;
    the.as_label().is_some().then_some(the)
}

/// `(deduce {:when #{premise…} :assert #{head…} :key value…})` as the `deduce` that concludes
/// each head.
pub(super) fn expand_each(form: &Syntax, _: &str) -> Result<Option<Made>, Refused> {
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
    let Syntax::Tuple(heads) = head else {
        return match is_fact(head) {
            true => Err(wrong(
                head,
                "is a head of `deduce*` not in a list: `(deduce {:when #{premise…}
                                                                 :assert #{(?a :rel v) (?b :rel v)}})` takes its heads in a list",
            )),
            false => Ok(None),
        };
    };
    unnamed(form, operand)?;
    let made = core(
        form,
        "deduce",
        vec![("when", set(body.to_vec())), ("assert", set(heads.clone()))],
        &attributes,
    )?;
    Ok(Made::one("deduce*", made))
}
