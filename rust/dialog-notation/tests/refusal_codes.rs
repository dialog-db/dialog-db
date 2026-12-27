//! A rule about syntax refuses a form with a code its author chooses,
//! `(refusal ?part "why" :app/code)`, and a caller tells one refusal of
//! a macro from another by that code (the milestone "Macros as data",
//! delivery (d), criterion 5).

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::{Analyzer, Error};

#[path = "support/driven.rs"]
mod driven;

/// A document's macro `app/greet`: a greeting of a keyword is refused with
/// one code, a greeting of a list with another, and a greeting of text
/// with no code, the generic refusal.
const GREET: &str = r#"
(deduce {:when   #{(?f :syntax-form `(app/greet ?who)) (keyword ?who)}
         :assert #{(refusal ?who "is a keyword, and a greeting names someone" :app/keyword-greeted)}
         :name   :app/greet})
(deduce {:when   #{(?f :syntax-form `(app/greet ?who)) (list ?who)}
         :assert #{(refusal ?who "is a list, and a greeting names someone" :app/list-greeted)}
         :name   :app/greet})
(deduce {:when   #{(?f :syntax-form `(app/greet ?who)) (unless (keyword ?who)) (unless (list ?who))}
         :assert #{(refusal ?who "is not greeted yet")}
         :name   :app/greet})
"#;

/// The refusals a check of `text` gives, each the error it is.
async fn refusals(text: &str) -> Result<Vec<Error>> {
    let analyzer = Analyzer::new()?;
    let checked = driven::check(&analyzer, text).await?;
    Ok(checked
        .refusals()
        .filter_map(|diagnostic| diagnostic.refusal.clone())
        .collect())
}

/// Each refusal of the macro carries the code its clause names, and the
/// message it wrote; a clause that names none refuses as before.
#[dialog_common::test]
async fn it_refuses_with_the_code_its_author_chose() -> Result<()> {
    let keyword = refusals(&format!("{GREET}\n(app/greet :someone)")).await?;
    assert!(
        matches!(keyword.as_slice(), [Error::Coded(code, said)]
            if code == "app/keyword-greeted"
                && said.ends_with("is a keyword, and a greeting names someone")),
        "{keyword:?}"
    );
    let list = refusals(&format!("{GREET}\n(app/greet [:ann :bo])")).await?;
    assert!(
        matches!(list.as_slice(), [Error::Coded(code, _)] if code == "app/list-greeted"),
        "{list:?}"
    );
    let text = refusals(&format!("{GREET}\n(app/greet \"Ann\")")).await?;
    assert!(
        matches!(text.as_slice(), [Error::Refused(said)] if said.ends_with("is not greeted yet")),
        "{text:?}"
    );
    Ok(())
}

/// A code is the author's own, so it is namespaced: a refusal whose code
/// has no namespace, or is no keyword, is refused where the rule about
/// syntax is read, as any malformed rule about syntax is.
#[dialog_common::test]
async fn it_refuses_a_code_with_no_namespace_where_the_rule_is_read() -> Result<()> {
    for code in [":greeted", "\"app/greeted\"", "42", "?code"] {
        let rule = format!(
            r#"(deduce {{:when   #{{(?f :syntax-form `(app/greet ?who))}}
         :assert #{{(refusal ?who "is not greeted" {code})}}
         :name   :app/greet}})"#
        );
        let refused = refusals(&rule).await?;
        assert!(
            matches!(refused.as_slice(), [Error::Refused(said)]
                if said.contains("a refusal's code is a namespaced keyword")),
            "{code}: {refused:?}"
        );
    }
    Ok(())
}

/// `(quote)` with nothing in it is the name a set keeps its members under
/// in the rules the driver writes. No document says it, in a write, a read,
/// a rule, a rule about syntax or what one expands to; a quoted one is a
/// form like any other.
#[dialog_common::test]
async fn it_refuses_a_quote_of_nothing_where_it_is_written() -> Result<()> {
    const CLAIMS: &str =
        "(claim :q/any :the xyz.q/any :as any) (claim :q/seen :the xyz.q/seen :as any)";
    for form in [
        "(assert (person:q :q/any (quote)))",
        "(assert (person:q :q/any [1 (quote)]))",
        "(select (?p :q/any (quote)))",
        "(concept (?p :q/seen ?v) (?p :q/any ?v) (unless (?p :q/any (quote))))",
        "(concept (?f :syntax-expansion* `(assert (person:q :q/any (quote))))
           (?f :syntax-form `(app/q)))
         (app/q)",
    ] {
        let given = refusals(&format!("{CLAIMS} {form}")).await?;
        assert!(
            matches!(given.as_slice(), [Error::Refused(why)] if why.contains("(quote) quotes nothing")),
            "{form}: {given:?}"
        );
    }
    // A rule about syntax compares with no quoted form yet, this one neither.
    let compared = "(concept (?f :syntax-expansion* `(assert (person:q :q/any 1)))
           (?f :syntax-form `(app/q ?part)) (?part = (quote)))";
    let given = refusals(&format!("{CLAIMS} {compared}")).await?;
    assert!(
        matches!(given.as_slice(), [Error::Unsupported(_)]),
        "{given:?}"
    );
    let quoted = format!("{CLAIMS} (assert (person:q :q/any '(quote)))");
    assert_eq!(refusals(&quoted).await?, []);
    Ok(())
}
