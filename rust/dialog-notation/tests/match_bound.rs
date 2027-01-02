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

/// A struct pattern that says many keys a form may leave out is refused where
/// its rule is read, and one that says as many as it may is matched.
#[dialog_common::test]
async fn it_bounds_the_keys_a_struct_pattern_may_leave_out() -> Result<()> {
    let rule = |count: usize| {
        let keys: Vec<String> = (0..count)
            .map(|at| format!(":p{at} (option ?p{at})"))
            .collect();
        format!(
            "(concept :app/slow :the demo.app/slow :as boolean)
             (deduce {{:when #{{(?form :syntax-form `(app/slow {{:f0 _ {}}}))}}
              :assert #{{(?form :syntax-expansion* `(assert (app:x :app/slow true)))}}}})
             (app/slow {{:f0 0}})",
            keys.join(" ")
        )
    };
    assert_eq!(refusals(&rule(63)).await?, []);
    let refused = refusals(&rule(64)).await?;
    assert!(
        matches!(refused.first(), Some(Error::Refused(why)) if why.contains("64 keys")),
        "{:?}",
        short(&refused)
    );
    Ok(())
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
        "(concept :app/slow :the demo.app/slow :as boolean)
         (deduce {{:when   #{{(?form :syntax-form `(app/slow {{{} :never (no ?g) ... _}}))}}
         :assert #{{(?form :syntax-expansion* `(assert (app:x :app/slow true)))}}}} @name :app/slow)",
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

/// A large pattern that fits no form costs its form no refusal of its own,
/// against a map of seven entries or of six hundred: the rule does not
/// apply, and the form is one nothing says. The expander before gave up on
/// the second.
#[dialog_common::test]
async fn it_takes_a_large_pattern_that_fits_nothing_as_one_that_does_not_apply() -> Result<()> {
    for count in [7, 600] {
        let refused = refusals(&format!(
            "{}\n(app/slow {{{}}})",
            slow_rule(),
            fields(count)
        ))
        .await?;
        assert!(
            // Which key it lacks is said where finding it takes no more
            // than one form may.
            matches!(refused.as_slice(), [Error::Lacking(..) | Error::Unknown(_)]),
            "{count}: {:?}",
            short(&refused)
        );
    }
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
            "(deduce {{:when #{{(?form :syntax-form `(app/q ?big ... ?x))}} \
             :assert #{{(?form :syntax-expansion* `{template})}}}} @name :app/q)\n\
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
        .map(|at| format!("(concept :g/f{at} :the xyz.g/f{at} :as text)"))
        .collect();
    let conclusions: Vec<String> = (0..31)
        .map(|at| format!("(?form :syntax-expansion* `(assert (?e :g/f{at} ?t)))"))
        .collect();
    let rule = format!(
        "{}\n(deduce {{:when #{{(?form :syntax-form `(app/ent ?e ?t))}} :assert #{{{}}}}})",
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
        "(concept :g/id :the xyz.g/id :as text)\n\
         (deduce {{:when #{{(?form :syntax-form `(app/doc ?e ?t))}} \
         :assert #{{(?form :syntax-expansion* `(assert (?e :g/id ?t)))}}}})\n{}",
        uses.join("\n")
    ))
    .await?;
    assert!(refused.is_empty(), "{:?}", short(&refused));
    Ok(())
}
