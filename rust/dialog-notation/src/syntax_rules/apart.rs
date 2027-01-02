//! The warning of two rules that conclude different things of one form.
//!
//! Every expansion of a form is kept, and every claim, deduction and
//! induction it stands for, whichever rules conclude them. Where two
//! rules conclude different ones of one form the author is told, at the
//! form, which two rules they are: it may be meant, and it may be that
//! neither author knew of the other's rule.
//!
//! Which pairs are told of is said by rules of Dialog's own over
//! `:syntax-origin*` and the relations a conclusion is read by
//! ([`RULES`]), evaluated by the engine as any rule is. They are asked
//! only about a form that two rules concluded different things of, and
//! are compiled the first time there is one, so a compile with no such
//! form pays for none of it. The driver says the pair in words, since the
//! names of rules are its own to say.

use std::sync::OnceLock;

use dialog_query::DeductiveRule;
use dialog_query::query::PremiseQuery;

use super::lower::READ_CLAIMS;
use crate::check::check;
use crate::{Analyzer, Error, Step};

/// The field of a pair that holds the rule that concluded something the
/// other did not.
pub(super) const ONE: &str = "one";
/// The field that holds the other rule.
pub(super) const OTHER: &str = "other";

/// The rules that say which two rules concluded different things of a
/// form: `?one` concluded a form `?made` that `?other`, which concluded
/// something of the same form too, did not. A rule is never the other of
/// itself, and two rules that concluded the same forms are no pair.
///
/// What an error or a warning says is not compiled, so it is not among
/// what is compared.
///
/// Nor are two a member approved together ([`Approvals`](super::Approvals)).
/// A pair may come both ways round, and the driver tells it once; so it
/// gives each approval both ways round.
pub(super) const RULES: &str = r#"
(concept :syntax-rule/compiled :the syntax.rule/compiled :as any)
(concept :syntax-rule/apart :the syntax.rule/apart :as any)
(rule (deduce (?form :syntax-rule/compiled* {:concluded ?made :rule ?rule}))
  (?form :syntax-origin* {:concluded ?made :rule ?rule} :in :session)
  (?form :syntax-expansion* ?made :in :session))
(rule (deduce (?form :syntax-rule/compiled* {:concluded ?made :rule ?rule}))
  (?form :syntax-origin* {:concluded ?made :rule ?rule} :in :session)
  (?form :syntax-concept* ?made :in :session))
(rule (deduce (?form :syntax-rule/compiled* {:concluded ?made :rule ?rule}))
  (?form :syntax-origin* {:concluded ?made :rule ?rule} :in :session)
  (?form :syntax-deduction* ?made :in :session))
(rule (deduce (?form :syntax-rule/compiled* {:concluded ?made :rule ?rule}))
  (?form :syntax-origin* {:concluded ?made :rule ?rule} :in :session)
  (?form :syntax-induction* ?made :in :session))
(rule (deduce (?form :syntax-rule/apart* {:one ?one :other ?other}))
  (?form :syntax-rule/compiled* {:concluded ?made :rule ?one})
  (?form :syntax-rule/compiled* {:concluded ?its :rule ?other})
  (?same = {:concluded ?made :rule ?other})
  (unless (?form :syntax-rule/compiled* ?same))
  (unless (?one :syntax-approved-with* ?other :in :session)))
(select (?form :syntax-rule/apart* ?pair))
"#;

/// The rules compiled, and the query of the pairs.
#[derive(Debug)]
pub(super) struct Apart {
    pub(super) rules: Vec<DeductiveRule>,
    pub(super) ask: PremiseQuery,
}

/// [`RULES`], compiled the first time a form asks for them.
pub(super) fn apart() -> Result<&'static Apart, Error> {
    static APART: OnceLock<Result<Apart, Error>> = OnceLock::new();
    APART.get_or_init(compiled).as_ref().map_err(Clone::clone)
}

fn compiled() -> Result<Apart, Error> {
    let analyzer = Analyzer::new()?;
    let checked = check(&analyzer, &format!("{READ_CLAIMS}{RULES}"));
    if let Some(refusal) = checked.refusals().next() {
        return Err(Error::Refused(format!(
            "the rules that tell two rules apart are refused: {}",
            refusal.message
        )));
    }
    let mut rules = Vec::new();
    let mut ask = None;
    for step in checked.steps() {
        match step {
            Step::Deduce(rule) => rules.push(rule.rule.clone().laid()),
            Step::Query(query) => ask = Some(super::engine::origin(&query.select)?),
            _ => {}
        }
    }
    let ask =
        ask.ok_or_else(|| Error::Read("the rules that tell two rules apart ask nothing".into()))?;
    Ok(Apart { rules, ask })
}
