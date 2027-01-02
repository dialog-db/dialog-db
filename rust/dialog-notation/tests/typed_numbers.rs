//! A number written with its type, `(natural 1)`, is held to the claim it is
//! written into as the bare number is (#2204): it is taken where a read by the
//! claim answers it, and refused where none does or where one answers another
//! number, in the relation's own name and in the primitive form, as a fact and
//! as what a rule concludes or writes.

#![allow(deprecated)]

use anyhow::Result;
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Error, Step};

#[path = "support/session.rs"]
mod session;

use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// What a claim types its value.
const KINDS: [&str; 15] = [
    "text",
    "boolean",
    "entity",
    "keyword",
    "symbol",
    "bytes",
    "#[:lo :hi]",
    "any",
    "natural",
    "natural8",
    "natural64",
    "integer",
    "integer8",
    "integer64",
    "float",
];

/// Numbers written with their type, each with the bare number it is.
const NUMBERS: [(&str, &str); 16] = [
    ("(natural 1)", "1"),
    ("(natural8 1)", "1"),
    ("(natural 200)", "200"),
    ("(natural 300)", "300"),
    ("(natural 9007199254740993)", "9007199254740993"),
    ("(integer 1)", "1"),
    ("(integer -1)", "-1"),
    ("(integer8 -1)", "-1"),
    ("(integer -300)", "-300"),
    ("(float 1.0)", "1.0"),
    ("(float 1.5)", "1.5"),
    ("(float 0.1)", "0.1"),
    ("(float 300.0)", "300.0"),
    ("(float 1e300)", "1e300"),
    // Of more digits than a float holds.
    ("(float 0.1234567890123456789)", "0.1234567890123456789"),
    ("(natural 12345678901234567890)", "12345678901234567890"),
];

/// Whether a claim of `kind` takes the number: said here once more, by what
/// each type holds, and not asked of the notation.
fn takes(kind: &str, number: &str) -> Result<bool> {
    let number: f64 = number.parse()?;
    let whole = number.fract() == 0.0;
    Ok(match kind {
        "any" | "float" => true,
        "natural" => whole && (0.0..1e30).contains(&number),
        "natural8" => whole && (0.0..=255.0).contains(&number),
        "natural64" => whole && (0.0..1.8e19).contains(&number),
        "integer" => whole && number.abs() < 1e30,
        "integer8" => whole && (-128.0..=127.0).contains(&number),
        "integer64" => whole && number.abs() < 9e18,
        _ => false,
    })
}

fn claims(kind: &str) -> String {
    format!("(concept :c/v :the xyz.c/v :as {kind}) (concept :c/on :the xyz.c/on :as boolean)")
}

/// `value` written under `:c/v` as `kind`: in the relation's own name, and in
/// the primitive form.
fn writes(kind: &str, value: &str) -> [String; 2] {
    let layer = if kind == "deduce" { "_" } else { ":memory" };
    let own = format!("(?e :c/v {value})");
    let primitive = format!("({layer} claim-one {{:the :xyz.c/v :of ?e :is {value}}})");
    [own, primitive].map(|write| match kind {
        "assert" => format!("(assert {})", write.replace("?e", "c:1")),
        _ => format!(
            "({kind} {{:when #{{(:memory claim-one {{:the :xyz.c/on :of ?e :is true}})}} \
             :assert #{{{write}}}}})"
        ),
    })
}

fn refusals(text: &str) -> Result<Vec<Error>> {
    Ok(check(&Analyzer::new()?, text)
        .refusals()
        .filter_map(|refused| refused.refusal.clone())
        .collect())
}

/// Every number into every claim, in both forms: as a fact, and as what a
/// `deduce` and an `induce` conclude. Each has the verdict of the bare number.
#[dialog_common::test]
fn it_holds_a_typed_number_to_the_claim_as_the_bare_one_is() -> Result<()> {
    let mut wrong = Vec::new();
    for kind in KINDS {
        for (typed, bare) in NUMBERS {
            let taken = takes(kind, bare)?;
            for form in ["assert", "deduce", "induce"] {
                for value in [typed, bare] {
                    for write in writes(form, value) {
                        let refused = refusals(&format!("{} {write}", claims(kind)))?;
                        let as_said = match taken {
                            true => refused.is_empty(),
                            false => matches!(refused.as_slice(), [Error::Refused(_)]),
                        };
                        if !as_said {
                            wrong.push(format!("{kind}: {write}: {refused:?}"));
                        }
                    }
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// What is taken is read by the claim, and is the number that was written: as
/// a fact and as what a rule concludes, in both forms.
#[dialog_common::test]
async fn it_reads_every_typed_number_a_claim_takes() -> Result<()> {
    for kind in KINDS {
        for (typed, bare) in NUMBERS {
            if !takes(kind, bare)? {
                continue;
            }
            for form in ["assert", "deduce", "induce"] {
                for write in writes(form, typed) {
                    let mut notebook = Notebook::open().await?;
                    let text = format!("{} {write}", claims(kind));
                    notebook.submit(&text).await?;
                    notebook.submit("(assert (c:1 :c/on true))").await?;
                    let read = notebook.submit("(select (?e :c/v ?x))").await?.0;
                    let [row] = read.as_slice() else {
                        anyhow::bail!("{kind}: {write}: {read:?}");
                    };
                    let row = row.trim_start_matches("(c:1 :c/v ").trim_end_matches(')');
                    // A float is the float nearest the number.
                    assert_eq!(row.parse::<f64>()?, bare.parse::<f64>()?, "{kind}: {write}");
                }
            }
        }
    }
    Ok(())
}

/// What is refused writes nothing, the good fact beside it included, and says
/// which value is of the wrong type.
#[dialog_common::test]
async fn it_writes_nothing_where_a_typed_number_is_refused() -> Result<()> {
    for (kind, value, why) in [
        (
            "text",
            "(natural 1)",
            "`(natural 1)` is no text: as text it is `\"1\"`",
        ),
        ("natural", "(integer -1)", "`(integer -1)` is no natural"),
        (
            "natural8",
            "(natural 300)",
            "`(natural 300)` is no natural8",
        ),
        // A read by the claim would answer 1.
        (
            "natural",
            "(float 1.5)",
            "`(float 1.5)` is no natural: write the whole number meant",
        ),
        (
            "natural",
            "(float 1.1234567890123456789)",
            "`(float 1.1234567890123456789)` is no natural: write the whole number meant",
        ),
    ] {
        for write in writes("assert", value) {
            let mut notebook = Notebook::open().await?;
            notebook.submit(&claims(kind)).await?;
            let text = format!("(assert (c:9 :c/on true)) {write}");
            let refused = refusals(&format!("{} {text}", claims(kind)))?;
            assert!(
                matches!(refused.as_slice(), [Error::Refused(said)] if said.contains(why)),
                "{write}: {refused:?}"
            );
            assert!(notebook.submit(&text).await.is_err(), "{write}");
            for all in ["(select (?e :c/on ?x))", "(select (?e :c/v ?x))"] {
                assert_eq!(notebook.submit(all).await?.0, Vec::<String>::new());
            }
        }
    }
    Ok(())
}

/// A rule that concludes a typed number is one rule in both forms.
#[dialog_common::test]
fn it_is_one_rule_in_the_own_name_and_in_the_primitive_form() -> Result<()> {
    let rule = |kind: &str, text: &str| -> Result<String> {
        let checked = check(&Analyzer::new()?, &format!("{} {text}", claims(kind)));
        assert_eq!(checked.refusals().next(), None, "{text}");
        let mut rules = checked.steps().iter().filter_map(|step| match step {
            Step::Deduce(rule) => Some(rule.this().to_string()),
            Step::Induce(rule) => Some(rule.this().to_string()),
            _ => None,
        });
        rules
            .next()
            .ok_or_else(|| anyhow::anyhow!("no rule: {text}"))
    };
    for (kind, value) in [
        ("float", "(natural 1)"),
        ("natural8", "(natural 1)"),
        ("natural", "(integer 1)"),
    ] {
        for form in ["deduce", "induce"] {
            let [own, primitive] = writes(form, value);
            assert_eq!(rule(kind, &own)?, rule(kind, &primitive)?, "{own}");
        }
    }
    Ok(())
}

/// Each entry of a collection is a fact, so a typed number is held to what the
/// collection keeps as the bare number is, and what is taken is read back.
#[dialog_common::test]
async fn it_holds_an_entry_of_a_collection_as_the_bare_number_is() -> Result<()> {
    let mut wrong = Vec::new();
    for kind in KINDS {
        let claims = claims(&format!("{{text {kind}}}")).replace("xyz.c/v", "xyz.c.v");
        for (typed, bare) in NUMBERS {
            let taken = takes(kind, bare)?;
            for form in ["assert", "deduce", "induce"] {
                for value in [typed, bare] {
                    let [write, _] = writes(form, &format!(r#"{{"a" {value}}}"#));
                    let refused = refusals(&format!("{claims} {write}"))?;
                    if refused.is_empty() != taken {
                        wrong.push(format!("{kind}: {write}: {refused:?}"));
                    } else if taken && value == typed {
                        let mut notebook = Notebook::open().await?;
                        notebook.submit(&format!("{claims} {write}")).await?;
                        notebook.submit("(assert (c:1 :c/on true))").await?;
                        let ask = r#"(select (c:1 :c/v {"a" ?x}))"#;
                        let read = notebook.submit(ask).await?.0;
                        let row = read.first().map(|row| {
                            row.trim_start_matches(r#"(c:1 :c/v {"a" "#)
                                .trim_end_matches("})")
                                .parse::<f64>()
                        });
                        if read.len() != 1 || row != Some(bare.parse::<f64>()) {
                            wrong.push(format!("{kind}: {write}: read {read:?}"));
                        }
                    }
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// Inside a record or a list a number is written bare, in both forms: one
/// written with its type is no data there, whatever the member takes.
#[dialog_common::test]
fn it_takes_no_typed_number_inside_a_record_or_a_list() -> Result<()> {
    for (kind, value) in [
        ("{:n natural}", "{:n VALUE}"),
        ("{:n any}", "{:n VALUE}"),
        ("any", "[VALUE 2]"),
    ] {
        for form in ["assert", "deduce", "induce"] {
            for write in writes(form, value) {
                let claims = claims(kind);
                let bare = write.replace("VALUE", "1");
                let refused = refusals(&format!("{claims} {bare}"))?;
                assert_eq!(refused, [], "{kind}: {bare}");
                let typed = write.replace("VALUE", "(natural 1)");
                let refused = refusals(&format!("{claims} {typed}"))?;
                assert!(
                    matches!(refused.as_slice(), [Error::Refused(_)]),
                    "{kind}: {typed}: {refused:?}"
                );
            }
        }
    }
    Ok(())
}

/// Of a name claimed for several types, a typed number is the one's that
/// takes it, as the bare number is.
#[dialog_common::test]
fn it_chooses_the_claim_that_takes_a_typed_number() -> Result<()> {
    let claims = "(concept :c/v :the xyz.c/v :as text) (concept :c/v :the xyz.c/w :as natural)";
    for value in ["1", "(natural 1)", "(integer 1)"] {
        let text = format!("{claims} (assert (c:1 :c/v {value}))");
        assert_eq!(refusals(&text)?, [], "{value}");
    }
    for value in ["-1", "(integer -1)"] {
        let refused = refusals(&format!("{claims} (assert (c:1 :c/v {value}))"))?;
        assert!(
            matches!(refused.as_slice(), [Error::Unfitting(..)]),
            "{value}: {refused:?}"
        );
    }
    Ok(())
}

/// A refusal that says what a premise gives says the type of a typed number,
/// tied by an `=` or a fallback, and never that it is a record.
#[dialog_common::test]
fn it_says_the_type_of_a_typed_number_it_refuses() -> Result<()> {
    for (typed, word) in [("(natural 1)", "natural"), ("(float 1.5)", "float")] {
        for body in [
            format!("(?e :c/on true) (?x = {typed})"),
            format!("(?e :c/v (option ?y)) ({{:source ?y :fallback {typed}}} coalesce ?x)"),
        ] {
            let text = format!("{} (rule (deduce (?e :c/v ?x)) {body})", claims("text"));
            let refused = refusals(&text)?;
            let [error] = refused.as_slice() else {
                panic!("{body}: {refused:?}");
            };
            let said = error.to_string();
            assert!(said.contains(word) && !said.contains("record"), "{said}");
        }
    }
    Ok(())
}
