//! `rule`, an effect: what is written when the facts it reads come to hold.
//!
//! ```clj
//! (rule (?todo :todo/toggle! {}) @name :app.todo/flip
//!   (?todo :todo/status ?s) (?s boolean-not ?next)
//!   (assert (?todo :todo/status ?next)))
//! ```
//!
//! What it writes is each `(assert FACT)` and `(retract FACT)` among its
//! parts, one fact each, its layer inside the fact; every other part is a
//! premise, `(unless …)` among them. The parts stand in any order: it is one
//! rule, whichever is first. What is said of it, `:description "…"`, follows
//! the first part.
//!
//! It fires when its premises all match, whichever fact completes the match.
//! Its `:on` is told from them and not from their order: the command it reads,
//! or each relation it reads where it reads none (`resolve.rs`, `told`).
//!
//! Its `:on` is part of what the rule is. Its name is not: `@name` is
//! said of the rule and is no part of the form (`relate.rs`).

use crate::Error;
use crate::syntax::Syntax;

use super::{Made, Parts, Refused, core, parts, refused, set, unnamed, wrong};

const EMPTY: &str = "reads nothing and writes nothing: a rule that writes is `(rule (_ \
                     :todo/toggle! {:todo ?todo}) (?todo :todo/status ?s) (assert …))`, its parts \
                     in any order";

const UNREAD: &str = "reads no command and no fact, and a rule writes while its conditions are met: \
                      give it one beside what it writes, a command, `(_ :todo/toggle! {:todo \
                      ?todo})`, or a fact it reads";

/// `(rule part :key value… part…)` as the `induce` it is.
///
/// ```clj
/// (induce {:when    #{(?todo :todo/toggle! {}) (?todo :todo/status ?s) (?s boolean-not ?next)}
///          :assert  #{(?todo :todo/status ?next)}
///          :retract #{}
///          :on      _})
/// ```
///
/// One that reads nothing, and one that writes nothing, are refused.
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
            true => Err(wrong(form, EMPTY)),
            false => Ok(None),
        };
    };
    unnamed(form, operand)?;
    let members = std::iter::once(head).chain(body);
    let Writes {
        premises,
        assert,
        retract,
    } = writes(members).map_err(|error| refused(form, error))?;
    let uninstalls =
        |premise: &Syntax| premise.applies() == Some(crate::phase::document::UNINSTALL);
    if premises.iter().any(uninstalls) {
        return Err(wrong(
            form,
            "uninstalls a definition: `(uninstall deduce:1:…)` stands on its own in a document, and no \
             rule does it",
        ));
    }
    if assert.is_empty() && retract.is_empty() {
        return Err(wrong(
            form,
            "is a rule that writes nothing: among its parts stands what it writes, `(assert \
             (?todo :todo/status ?next))` or `(retract …)`",
        ));
    }
    if premises.is_empty() {
        return Err(wrong(form, UNREAD));
    }
    let made = core(
        form,
        "induce",
        vec![
            ("when", set(premises)),
            ("assert", set(assert)),
            ("retract", set(retract)),
            ("on", Syntax::Blank),
        ],
        &attributes,
    )?;
    Ok(Made::one("rule", made))
}

/// The parts of an effect, by what each is.
struct Writes {
    /// What it reads.
    premises: Vec<Syntax>,
    /// The fact of each `(assert FACT)`.
    assert: Vec<Syntax>,
    /// The fact of each `(retract FACT)`.
    retract: Vec<Syntax>,
}

/// What each of `members` of an effect is. A write that is not one fact,
/// `(assert A B)` or `(assert (…) :in :session)`, is refused, saying how it
/// is written ([`miswritten`]), and so is an `assert*` or `retract*` among
/// it, [`Error::Retired`].
fn writes<'a>(members: impl Iterator<Item = &'a Syntax>) -> Result<Writes, Error> {
    let mut premises = Vec::new();
    let mut assert = Vec::new();
    let mut retract = Vec::new();
    for form in members {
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
    Ok(Writes {
        premises,
        assert,
        retract,
    })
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
            "{form} is no one fact: a rule writes one fact a `({word} …)`, so write each \
             in its own"
        ),
    })
}
