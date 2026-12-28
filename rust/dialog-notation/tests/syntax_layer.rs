//! The layer a rule about syntax may name: a form being compiled is in
//! `:memory`, and nothing of it is anywhere else.

use anyhow::Result;
use dialog_notation::Error;

#[path = "support/driven.rs"]
mod driven;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// What is said of a form being compiled is in `:memory`, so a rule that says
/// so is the rule that names no layer, under one name.
#[dialog_common::test]
async fn it_reads_a_rule_in_memory_as_one_that_names_no_layer() -> Result<()> {
    let rule = |layer: &str| {
        format!(
            "(rule (deduce (?f :syntax-expansion* `(assert (?i :app/bought true)){layer})) \
                     (?f :syntax-form `(app/buy ?i){layer}))"
        )
    };
    let named = driven::expanded(&[&rule(" :in :memory")], "(app/buy item:1)").await??;
    let plain = driven::expanded(&[&rule("")], "(app/buy item:1)").await??;
    assert_eq!(named.forms, plain.forms);
    assert_eq!(named.forms.len(), 1);
    let stored = |text: &str| dialog_notation::syntax_rules::stored(&driven::one(text), &[]);
    assert_eq!(
        stored(&rule(" :in :memory"))?.entity(),
        stored(&rule(""))?.entity()
    );
    Ok(())
}

/// No other layer holds anything of a form, so a rule that names one, in a
/// premise, under `unless` or in its conclusion, is refused where it is
/// written.
#[dialog_common::test]
async fn it_refuses_a_rule_about_syntax_of_another_layer() -> Result<()> {
    let head = "(?f :syntax-expansion* `(assert (?i :app/bought true))";
    let form = "(?f :syntax-form `(app/buy ?i)";
    for layer in [":session", ":channel", "?layer", "_", "layer:other"] {
        for rule in [
            format!("(rule (deduce {head})) {form} :in {layer}))"),
            format!("(rule (deduce {head} :in {layer})) {form}))"),
            format!(
                "(rule (deduce {head})) {form}) (unless (?f :syntax-expansion* _ :in {layer})))"
            ),
        ] {
            let refused = driven::expanded(&[&rule], "(app/buy item:1)").await;
            let error = match refused {
                Err(error) => error.downcast::<Error>()?,
                Ok(Err(error)) => error,
                Ok(Ok(made)) => anyhow::bail!("{rule} is accepted: {:?}", made.forms),
            };
            assert!(
                matches!(&error, Error::FormLayer(_, said) if said == layer),
                "{rule}: {error:?}"
            );
        }
    }
    Ok(())
}
