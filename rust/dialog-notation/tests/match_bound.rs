//! A rule about syntax whose set pattern could try more ways to take a
//! form's members than any check has time for is refused as an expansion
//! that does not end, naming the rule, instead of running on (the
//! milestone "Macros as data", delivery (a): a peer's looping macro is
//! refused at each use).

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::{Analyzer, Error, check};

/// A macro whose set pattern takes six members of any kind and then one
/// that no member is, `(:never ?g)`: against a set of `n` members it
/// tries every way to take six of them before the seventh fails, `n!/(n-6)!`.
const SLOW: &str = r#"
(deduce {:when   #{(expand (app/slow #{?a ?b ?c ?d ?e ?f (:never ?g)}))}
         :assert #{(syntax (assert (app:x :app/slow true)))}
         :name   :app/slow})
"#;

/// The refusals a check of `text` gives, each the error it is.
fn refusals(text: &str) -> Result<Vec<Error>> {
    let mut analyzer = Analyzer::new()?;
    let checked = check(&mut analyzer, text);
    Ok(checked
        .refusals()
        .filter_map(|diagnostic| diagnostic.refusal.clone())
        .collect())
}

/// Against twelve members the pattern would try about four million ways
/// before it fails: the form is refused as `Endless`, naming the rule,
/// and the check returns.
#[dialog_common::test]
fn it_refuses_a_set_match_past_its_tries_naming_the_rule() -> Result<()> {
    let refused = refusals(&format!(
        "{SLOW}\n(app/slow #{{1 2 3 4 5 6 7 8 9 10 11 12}})"
    ))?;
    assert!(
        matches!(refused.as_slice(), [Error::Endless(endless)]
            if endless.through == ["app/slow"] && endless.past.contains("a set pattern may try")),
        "{refused:?}"
    );
    Ok(())
}

/// Against seven members the same pattern fails within its tries, `7!`:
/// the rule does not apply, and the form is refused as any form no rule
/// expands is, not as one whose expansion does not end.
#[dialog_common::test]
fn it_takes_a_set_match_within_its_tries_as_one_that_does_not_apply() -> Result<()> {
    let refused = refusals(&format!("{SLOW}\n(app/slow #{{1 2 3 4 5 6 7}})"))?;
    assert!(
        !refused.is_empty()
            && !refused
                .iter()
                .any(|error| matches!(error, Error::Endless(_))),
        "{refused:?}"
    );
    Ok(())
}
