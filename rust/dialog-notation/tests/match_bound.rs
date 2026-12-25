//! What a rule about syntax may cost. A match or a template that costs
//! more than a check has time for refuses the form that asked for it, as
//! an expansion that does not end, naming the rule, instead of running
//! on: a peer's macro may be written so. The other forms of the text are
//! checked as they are, and so is a form the rule does not fit.
//!
//! What costs here is a map pattern that looks for many keys a form's
//! map does not have: each is compared with every key the map has
//! ([`absent`]). A set pattern that would have to be tried every way is
//! refused where its rule is read (`syntax_rules_engine.rs`), and one
//! that is taken parts its set in one pass.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::{Analyzer, Error};

#[path = "support/driven.rs"]
mod driven;

/// How many keys a costly rule looks for that no form here has.
const ABSENT: usize = 2_000;

/// `count` entries of a map pattern, each a key no form here has, marked
/// as one it may leave out.
fn absent(count: usize) -> String {
    (0..count)
        .map(|at| format!(":p{at} (option _)"))
        .collect::<Vec<_>>()
        .join(" ")
}

/// `count` entries of a map.
fn fields(count: usize) -> String {
    (0..count)
        .map(|at| format!(":f{at} {at}"))
        .collect::<Vec<_>>()
        .join(" ")
}

/// A macro whose pattern looks for [`ABSENT`] keys no form has, and then
/// for one under which no form has what it wants, so it never applies.
fn slow_rule() -> String {
    format!(
        "(deduce {{:when   #{{(?form :syntax/form `(app/slow {{{} :never (no ?g) ... _}}))}}
         :assert #{{(?form :syntax/expansion* `(assert (app:x :app/slow true)))}}
         :name   :app/slow}})",
        absent(ABSENT)
    )
}

/// The refusals a check of `text` gives, each the error it is.
async fn refusals(text: &str) -> Result<Vec<Error>> {
    let checked = driven::check(&Analyzer::new()?, text).await?;
    Ok(checked
        .refusals()
        .filter_map(|diagnostic| diagnostic.refusal.clone())
        .collect())
}

/// What `refused` says, each cut short: the forms here are long.
fn short(refused: &[Error]) -> Vec<String> {
    refused
        .iter()
        .map(|error| {
            let said = error.to_string();
            let from = said.chars().count().saturating_sub(300);
            said.chars().skip(from).collect()
        })
        .collect()
}

/// A match past its work refuses its form, and the form beside it is
/// refused only as one nothing defines.
#[dialog_common::test]
async fn it_refuses_the_form_whose_match_costs_past_its_work() -> Result<()> {
    let refused = refusals(&format!(
        "{}\n(app/slow {{{}}})\n(app/other 1)",
        slow_rule(),
        fields(600)
    ))
    .await?;
    assert!(
        matches!(refused.as_slice(), [Error::Endless(_), Error::Unknown(other)]
            if other == "(app/other 1)"),
        "{:?}",
        short(&refused)
    );
    Ok(())
}

/// Against a map of seven entries the same pattern fails within its
/// work: the rule does not apply, and the form is one no rule expands.
#[dialog_common::test]
async fn it_takes_a_match_within_its_work_as_one_that_does_not_apply() -> Result<()> {
    let refused = refusals(&format!("{}\n(app/slow {{{}}})", slow_rule(), fields(7))).await?;
    assert!(
        matches!(refused.as_slice(), [Error::Unknown(_)]),
        "{:?}",
        short(&refused)
    );
    Ok(())
}

/// A template that writes a binding of two thousand parts once for each
/// of two thousand items is refused, and one linear in its form is made:
/// twenty thousand items beside a binding of twenty thousand parts go on
/// to be refused only as a form nothing defines.
#[dialog_common::test]
async fn it_refuses_a_template_whose_fill_costs_past_its_work() -> Result<()> {
    let templated = |template: &str, count: usize| {
        let numbers: Vec<String> = (0..count).map(|at| at.to_string()).collect();
        let numbers = numbers.join(" ");
        format!(
            "(deduce {{:when #{{(?form :syntax/form `(app/q ?big ... ?x))}} \
             :assert #{{(?form :syntax/expansion* `{template})}} :name :app/q}})\n\
             (app/q [{numbers}] {numbers})"
        )
    };
    let refused = refusals(&templated("(app/r ... [?big ?x])", 2_000)).await?;
    assert!(
        matches!(refused.as_slice(), [Error::Endless(_)]),
        "{:?}",
        short(&refused)
    );
    let refused = refusals(&templated("(app/r ... ?x)", 20_000)).await?;
    assert!(
        matches!(refused.as_slice(), [Error::Unknown(_) | Error::Refused(_)]),
        "{:?}",
        short(&refused)
    );
    Ok(())
}

/// Many uses of a macro of many conclusions are taken, and so are uses
/// that carry long strings.
#[dialog_common::test]
async fn it_takes_many_uses_and_long_strings() -> Result<()> {
    let claims: Vec<String> = (0..31)
        .map(|at| format!("(claim (:g/f{at} text) :xyz.g/f{at})"))
        .collect();
    let conclusions: Vec<String> = (0..31)
        .map(|at| format!("(?form :syntax/expansion* `(assert (?e :g/f{at} ?t)))"))
        .collect();
    let rule = format!(
        "{}\n(deduce {{:when #{{(?form :syntax/form `(app/ent ?e ?t))}} :assert #{{{}}}}})",
        claims.join("\n"),
        conclusions.join(" ")
    );
    let uses: Vec<String> = (0..100)
        .map(|at| format!("(app/ent g:e{at} \"t\")"))
        .collect();
    let refused = refusals(&format!("{rule}\n{}", uses.join("\n"))).await?;
    assert!(refused.is_empty(), "{:?}", short(&refused));

    let long = "a".repeat(200_000);
    let uses: Vec<String> = (0..20)
        .map(|at| format!("(app/doc g:e{at} \"{long}{at}\")"))
        .collect();
    let refused = refusals(&format!(
        "(claim (:g/id text) :xyz.g/id)\n\
         (deduce {{:when #{{(?form :syntax/form `(app/doc ?e ?t))}} \
         :assert #{{(?form :syntax/expansion* `(assert (?e :g/id ?t)))}}}})\n{}",
        uses.join("\n")
    ))
    .await?;
    assert!(refused.is_empty(), "{:?}", short(&refused));
    Ok(())
}
