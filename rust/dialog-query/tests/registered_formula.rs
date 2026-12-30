//! A formula derived and registered outside `dialog-query`, as an application
//! does it: a premise built in Rust and one written as data are one, and a
//! name that isn't the application's to give is refused.

#![deny(missing_docs)]

use dialog_query::formula::registered::{
    ApplicationFormula, RegisterError, register, registered_name, registered_names,
};
use dialog_query::selection::Match;
use dialog_query::{
    DeductiveRule, DeductiveRuleDescriptor, Formula, FormulaQuery, Parameters, Proposition, Query,
    Term, Value,
};
use serde_json::json;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// The kind and the name a selector spells, `space:garden`.
#[derive(Formula, Debug, Clone)]
#[formula(name = "shop/selector")]
pub struct Selector {
    /// The selector.
    pub of: String,
    /// What comes before its first `:`.
    #[output(cost = 5)]
    pub kind: String,
    /// What comes after.
    #[output]
    pub name: String,
}

impl Selector {
    fn compute(input: SelectorInput) -> Vec<Self> {
        let SelectorInput { of } = input;
        of.split_once(':')
            .map(|(kind, name)| (kind.to_string(), name.to_string()))
            .into_iter()
            .map(|(kind, name)| Selector {
                of: of.clone(),
                kind,
                name,
            })
            .collect()
    }
}

/// Declares a formula named `$name` whose one output is its input.
macro_rules! named {
    ($kind:ident, $input:ident, $name:literal) => {
        /// A formula with a name.
        #[derive(Formula, Debug, Clone)]
        #[formula(name = $name)]
        pub struct $kind {
            /// What it is given.
            pub of: String,
            /// The same.
            #[output]
            pub is: String,
        }

        impl $kind {
            fn compute(input: $input) -> Vec<Self> {
                let $input { of } = input;
                vec![$kind { is: of.clone(), of }]
            }
        }
    };
}

named!(Impostor, ImpostorInput, "shop/selector");
named!(Slashless, SlashlessInput, "selector");
named!(Nested, NestedInput, "shop/a/b");
named!(Nameless, NamelessInput, "shop/");
named!(Spaced, SpacedInput, "shop/a b");
named!(Ours, OursInput, "dialog/selector");
named!(OurDomain, OurDomainInput, "dialog.rule/selector");
named!(Text, TextInput, "text/shout");
named!(Tree, TreeInput, "tree/leaf");

fn written() -> serde_json::Value {
    json!({
        "assert": "shop/selector",
        "where": {
            "of": { "?": { "name": "text" } },
            "kind": { "?": { "name": "kind" } },
            "name": { "?": {} }
        }
    })
}

/// The one premise, built from the derived query.
fn built() -> FormulaQuery {
    Query::<Selector> {
        of: Term::var("text"),
        kind: Term::var("kind"),
        name: Term::blank(),
    }
    .into()
}

#[dialog_common::test]
fn it_reads_a_registered_formula_written_as_data() -> anyhow::Result<()> {
    register::<Selector>()?;
    // Again, as a second part of the application may.
    register::<Selector>()?;
    assert_eq!(registered_name("shop/selector"), Some("shop/selector"));
    assert!(registered_names().contains(&Selector::NAME));

    let read: Proposition = serde_json::from_value(written())?;
    assert_eq!(read, Proposition::Formula(built()));
    assert_eq!(
        serde_json::to_value(&read)?,
        serde_json::to_value(Proposition::Formula(built()))?
    );
    let direct: FormulaQuery = serde_json::from_value(serde_json::to_value(built())?)?;
    assert_eq!(direct, built());
    Ok(())
}

/// One nothing registered is no formula, and a cell it has not is refused as
/// one of the engine's formulas is.
#[dialog_common::test]
fn it_refuses_what_is_not_registered() -> anyhow::Result<()> {
    register::<Selector>()?;
    let mut unknown = written();
    unknown["assert"] = json!("shop/unknown");
    let refused = serde_json::from_value::<Proposition>(unknown).map_err(|e| e.to_string());
    assert!(
        matches!(&refused, Err(reason) if reason.contains("shop/unknown")),
        "{refused:?}"
    );

    let mut mistyped = written();
    mistyped["where"]["of"] = json!(4);
    let refused = serde_json::from_value::<Proposition>(mistyped).map_err(|e| e.to_string());
    assert!(refused.is_err(), "{refused:?}");
    Ok(())
}

#[dialog_common::test]
fn it_computes_what_the_application_does() -> anyhow::Result<()> {
    register::<Selector>()?;
    let mut terms = Parameters::new();
    terms.insert(
        "of".into(),
        Term::Constant(Value::from("space:garden".to_string())),
    );
    terms.insert("kind".into(), Term::var("kind"));
    terms.insert("name".into(), Term::var("name"));
    let formula = built().with_parameters(terms)?;
    let rows = formula.compute(Match::new())?;
    let said: Vec<_> = rows
        .iter()
        .map(|row| (row.value_of("kind").cloned(), row.value_of("name").cloned()))
        .collect();
    let text = |text: &str| Some(Value::from(text.to_string()));
    assert_eq!(said, [(text("space"), text("garden"))]);
    Ok(())
}

/// A rule that asks one compiles, says which, and is the same rule read back
/// from the bytes it is laid as.
#[dialog_common::test]
fn it_compiles_a_rule_that_asks_one() -> anyhow::Result<()> {
    register::<Selector>()?;
    let rule = |formula: serde_json::Value| -> anyhow::Result<DeductiveRule> {
        let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
            "deduce": { "with": { "kind": { "the": "view/kind", "as": "text:" } } },
            "when": [
                {
                    "assert": { "with": { "text": { "the": "view/source", "as": "text:" } } },
                    "where": {
                        "this": { "?": { "name": "this" } },
                        "text": { "?": { "name": "text" } }
                    }
                },
                formula
            ]
        }))?;
        Ok(descriptor.compile()?)
    };
    let asking = rule(written())?;
    assert_eq!(asking.application_formula(), Some("shop/selector"));
    let read: DeductiveRule = serde_json::from_value(serde_json::to_value(&asking)?)?;
    assert_eq!(read.this(), asking.this());

    let own = rule(json!({
        "assert": "text/upper-case",
        "where": { "of": { "?": { "name": "text" } }, "is": { "?": { "name": "kind" } } }
    }))?;
    assert_eq!(own.application_formula(), None);
    Ok(())
}

/// A name that is another's, no name, or the engine's own is refused, and
/// nothing is registered under it.
#[dialog_common::test]
fn it_refuses_a_name_that_is_not_the_applications() -> anyhow::Result<()> {
    register::<Selector>()?;
    let taken = register::<Impostor>();
    assert!(
        matches!(&taken, Err(RegisterError::Taken { name }) if name == "shop/selector"),
        "{taken:?}"
    );
    for (refused, name) in [
        (register::<Slashless>(), "selector"),
        (register::<Nested>(), "shop/a/b"),
        (register::<Nameless>(), "shop/"),
        (register::<Spaced>(), "shop/a b"),
    ] {
        assert!(
            matches!(&refused, Err(RegisterError::Name { name: said }) if said == name),
            "{refused:?}"
        );
        assert_eq!(registered_name(name), None);
    }
    for (refused, name) in [
        (register::<Ours>(), "dialog/selector"),
        (register::<OurDomain>(), "dialog.rule/selector"),
        (register::<Text>(), "text/shout"),
        (register::<Tree>(), "tree/leaf"),
    ] {
        assert!(
            matches!(&refused, Err(RegisterError::Reserved { name: said, .. }) if said == name),
            "{refused:?}"
        );
        assert_eq!(registered_name(name), None);
    }
    Ok(())
}
