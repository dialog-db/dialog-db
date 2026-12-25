//! `effect`: what is written when a fact of its trigger comes to hold.
//!
//! ```clj
//! (effect (?todo :todo/toggle! {}) @name :app.todo/flip
//!   (?todo :todo/status ?s) (?s boolean/not ?next)
//!   (assert (?todo :todo/status ?next)))
//! ```
//!
//! Its head is a premise, and the head's relation is the trigger, `:on`,
//! which the check resolves to the attribute its claim keeps. What it
//! writes is each `(assert FACT)` and `(retract FACT)` of its body, one fact
//! each, its layer inside the fact; every other part of the body is a
//! premise, `(unless …)` among them.
//!
//! Its trigger is part of what the rule is. Its name is not: `@name` is
//! said of the rule and is no part of the form (`relate.rs`). It is revoked
//! by both, `(retract (effect :todo/toggle! @name :app.todo/flip))`.

use crate::Error;
use crate::syntax::Syntax;

use super::super::super::fact_parts;
use super::{Made, Parts, Refused, core, is_fact, parts, refused, set, unnamed, wrong};

const HEADLESS: &str = "has no head: an effect's first part is the fact of its trigger, `(effect \
                        (?todo :todo/toggle! {}) @name :app.todo/flip …)`";

/// `(effect head :key value… part…)` as the `induce` it is.
///
/// ```clj
/// (induce {:when    #{(?todo :todo/toggle! {}) (?todo :todo/status ?s) (?s boolean/not ?next)}
///          :assert  #{(?todo :todo/status ?next)}
///          :retract #{}
///          :on      :todo/toggle!})
/// ```
///
/// One with no head, and one that writes nothing, are refused.
pub(super) fn expand(form: &Syntax, _: &str) -> Result<Option<Made>, Refused> {
    let Some(operand) = form.operand() else {
        return Ok(None);
    };
    let Some(Parts {
        head,
        attributes,
        body,
    }) = parts(operand)
    else {
        return match operand.terms.is_empty() {
            true => Err(wrong(form, HEADLESS)),
            false => Ok(None),
        };
    };
    if !is_fact(head) {
        return Err(wrong(form, HEADLESS));
    }
    unnamed(form, operand)?;
    let Some(Writes {
        on,
        premises,
        assert,
        retract,
    }) = writes(head, body).map_err(|error| refused(form, error))?
    else {
        return Err(wrong(
            head,
            "is the head of an effect that writes nothing: its body holds what it writes, \
             `(assert (?todo :todo/status ?next))` or `(retract …)`",
        ));
    };
    let when = std::iter::once(head.clone()).chain(premises).collect();
    let made = core(
        form,
        "induce",
        vec![
            ("when", set(when)),
            ("assert", set(assert)),
            ("retract", set(retract)),
            ("on", on),
        ],
        &attributes,
    )?;
    Ok(Made::one("effect", made))
}

/// An effect's head and body, taken apart.
struct Writes {
    /// The relation of its head, its trigger.
    on: Syntax,
    /// The premises of its body.
    premises: Vec<Syntax>,
    /// The fact of each `(assert FACT)`.
    assert: Vec<Syntax>,
    /// The fact of each `(retract FACT)`.
    retract: Vec<Syntax>,
}

/// What `head` and `body` of an effect say, `None` where the head is no
/// fact of a relation written out or the body writes nothing. A write that
/// is not one fact, `(assert A B)` or `(assert (…) :in :session)`, is
/// refused, saying how it is written ([`miswritten`]), and so is an
/// `assert*` or `retract*` among it, [`Error::Retired`].
fn writes(head: &Syntax, body: &[Syntax]) -> Result<Option<Writes>, Error> {
    let Some(on) = fact_parts(head)
        .map(|(_, relation, _)| relation)
        .filter(|relation| relation.as_label().is_some())
    else {
        return Ok(None);
    };
    let mut premises = Vec::new();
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
            _ => premises.push(form.clone()),
        }
    }
    if assert.is_empty() && retract.is_empty() {
        return Ok(None);
    }
    Ok(Some(Writes {
        on: on.clone(),
        premises,
        assert,
        retract,
    }))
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

