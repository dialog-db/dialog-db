//! A write in the primitive form, `(:memory claim-one {:the … :of … :is …})`,
//! is held to the claim of its relation, as the same write in the relation's
//! own name is (#1296): what no read by the claim would answer is refused at
//! the check, and nothing is written.
//!
//! The primitive form is also what a rule is stored as, so a rule that is
//! taken is taken again in the form it is stored in.

#![allow(deprecated)]

use anyhow::Result;
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Error, Step};
use dialog_repository::Download;

#[path = "support/session.rs"]
mod session;

use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// `:c/raw` reads by any type what `:c/t` reads as text.
const CLAIMS: &str = "
(concept :c/t :the xyz.c/t :as text)
(concept :c/raw :the xyz.c/t :as any)
(concept :c/n :the xyz.c/n :as natural)
(concept :c/any :the xyz.c/any :as any)
(concept :c/r :the xyz.c/r :as {:x text})
(concept :c/e :the xyz.c/e :as #[:lo :hi])
(concept :c/k :the xyz.c.k :as {text natural})
(concept :c/two :the xyz.c/two :as text)
(concept :c/deux :the xyz.c/two :as natural)
(concept :c/go :the xyz.c/go :as {:n natural})";

/// The claims but `:c/raw`, by which `:xyz.c/t` takes a text alone.
fn held() -> String {
    CLAIMS.replace("(concept :c/raw :the xyz.c/t :as any)\n", "")
}

fn wrote(the: &str, is: &str) -> String {
    format!("(assert (:memory claim-one {{:the {the} :of c:1 :is {is}}}))")
}

/// A rule of `kind` writing `head` where `premise` holds.
fn rule(kind: &str, premise: &str, head: &str) -> String {
    format!("({kind} {{:when #{{{premise}}} :assert #{{{head}}}}})")
}

fn premise(the: &str, is: &str) -> String {
    format!("(:memory claim-one {{:the {the} :of ?e :is {is}}})")
}

fn refusals(claims: &str, text: &str) -> Result<Vec<Error>> {
    Ok(check(&Analyzer::new()?, &format!("{claims}\n{text}"))
        .refusals()
        .filter_map(|diagnostic| diagnostic.refusal.clone())
        .collect())
}

/// The primitive form and the identity of each rule `text` writes.
fn rules(claims: &str, text: &str) -> Result<Vec<String>> {
    let checked = check(&Analyzer::new()?, &format!("{claims}\n{text}"));
    let refused: Vec<_> = checked.refusals().collect();
    anyhow::ensure!(refused.is_empty(), "{text}: {refused:?}");
    Ok(checked
        .steps()
        .iter()
        .filter_map(|step| match step {
            Step::Deduce(rule) => Some(rule.this().to_string()),
            Step::Induce(rule) => Some(rule.this().to_string()),
            _ => None,
        })
        .collect())
}

async fn rows(notebook: &mut Notebook, select: &str) -> Result<Vec<String>> {
    let mut rows = notebook.submit(select).await?.0;
    rows.sort();
    Ok(rows)
}

/// Each is refused as its kind, says what is wrong with it, and writes
/// nothing, the good write beside it included.
#[dialog_common::test]
async fn it_refuses_a_value_the_claim_does_not_take_and_writes_nothing() -> Result<()> {
    type Refused = fn(&Error) -> bool;
    let refused: Refused = |error| matches!(error, Error::Refused(_));
    let unfitting: Refused = |error| matches!(error, Error::Unfitting(..));
    let mistyped: Refused = |error| matches!(error, Error::Mistyped(_));
    let into_text = ":memory claim-one {:the :xyz.c/t :of ?e :is ?x}";
    let cases: Vec<(String, Refused)> = vec![
        (wrote(":xyz.c/t", "7"), refused),
        (wrote(":xyz.c/n", r#""x""#), refused),
        (wrote(":xyz.c/r", r#"{:y "x"}"#), refused),
        (wrote(":xyz.c/r", "{}"), refused),
        (wrote(r#"{:domain :xyz.c.k :name "a"}"#, r#""x""#), refused),
        // Neither claim of the relation takes it.
        (wrote(":xyz.c/two", "true"), unfitting),
        (
            r#"(assert (:channel claim-one {:the :xyz.c/go :of c:1 :is {:n "x"}}))"#.into(),
            refused,
        ),
        // A rule's variable, by the type its premises read it as.
        (
            rule("induce", "(?e :c/n ?x)", &format!("({into_text})")),
            mistyped,
        ),
        (
            rule(
                "induce",
                &premise(":xyz.c/n", "(natural ?x)"),
                &format!("({into_text})"),
            ),
            mistyped,
        ),
        (
            rule(
                "induce",
                &premise(":xyz.c/n", "(natural ?x)"),
                "(?e :c/t ?x)",
            ),
            mistyped,
        ),
        (
            rule(
                "deduce",
                "(?e :c/n ?x)",
                "(_ claim-one {:the :xyz.c/t :of ?e :is ?x})",
            ),
            mistyped,
        ),
        // One read as any value, in either form of the write.
        (
            rule(
                "induce",
                &premise(":xyz.c/any", "?x"),
                &format!("({into_text})"),
            ),
            mistyped,
        ),
        (
            rule("induce", &premise(":xyz.c/any", "?x"), "(?e :c/t ?x)"),
            mistyped,
        ),
    ];
    let held = held();
    let mut notebook = Notebook::open().await?;
    notebook.submit(&held).await?;
    for (text, refused) in cases {
        let found = refusals(&held, &text)?;
        assert!(
            matches!(found.as_slice(), [error] if refused(error)),
            "{text}: {found:?}"
        );
        let submitted = notebook
            .submit(&format!(r#"(assert (c:2 :c/any "beside")) {text}"#))
            .await
            .map_err(|error| error.downcast::<Error>());
        assert!(
            matches!(&submitted, Err(Ok(error)) if refused(error)),
            "{text}: {submitted:?}"
        );
        // Read by any type, as no claim of the notebook hides it.
        for the in ["t", "n", "any", "r", "two", "e"] {
            let select = format!("(select (_ claim-one {{:the :xyz.c/{the} :of ?e :is ?x}}))");
            assert_eq!(
                rows(&mut notebook, &select).await?,
                Vec::<String>::new(),
                "{text}: {select}"
            );
        }
    }
    Ok(())
}

/// A value of several parts is of no type that holds one thing (#1887): it is
/// refused in the primitive form as in the relation's own name, as a fact, a
/// head and an effect, and a claim of `any` takes it in both.
#[dialog_common::test]
fn it_refuses_a_value_of_several_parts_where_one_stands() -> Result<()> {
    for value in ["[1 2]", "[]", "'(1 2)", "{:k 1}", "{}", "#{1 2}", "#{}"] {
        for kind in [
            "text",
            "natural",
            "boolean",
            "entity",
            "keyword",
            "bytes",
            "#[:lo :hi]",
            "any",
        ] {
            let claims = format!(
                "(concept :c/go :the xyz.c/go :as natural)(concept :c/v :the xyz.c/v :as {kind})"
            );
            let stored = |layer: &str, of: &str| {
                format!("({layer} claim-one {{:the :xyz.c/v :of {of} :is {value}}})")
            };
            let own = |of: &str| format!("({of} :c/v {value})");
            for (named, primitive) in [
                (
                    format!("(assert {})", own("c:1")),
                    format!("(assert {})", stored(":memory", "c:1")),
                ),
                (
                    rule("deduce", "(?e :c/go _)", &own("?e")),
                    rule("deduce", "(?e :c/go _)", &stored("_", "?e")),
                ),
                (
                    rule("induce", "(?e :c/go _)", &own("?e")),
                    rule("induce", "(?e :c/go _)", &stored(":memory", "?e")),
                ),
                (
                    format!("(rule (?e :c/go _) (assert {}))", own("?e")),
                    format!("(rule (?e :c/go _) (assert {}))", stored(":memory", "?e")),
                ),
            ] {
                for text in [named, primitive] {
                    let found = refusals(&claims, &text)?;
                    match kind {
                        "any" => assert!(found.is_empty(), "{text}: {found:?}"),
                        _ => assert!(
                            matches!(found.as_slice(), [Error::Refused(_)]),
                            "{kind}: {text}: {found:?}"
                        ),
                    }
                }
            }
        }
    }
    Ok(())
}

/// The refusal of a listed type names the cases, as the relation's own name
/// says it.
#[dialog_common::test]
fn it_refuses_a_case_the_claim_does_not_list_as_the_own_name_does() -> Result<()> {
    let held = held();
    let own = refusals(&held, "(assert (c:1 :c/e :mid))")?;
    let primitive = refusals(&held, &wrote(":xyz.c/e", ":mid"))?;
    assert_eq!(own.len(), 1, "{own:?}");
    assert_eq!(primitive.len(), 1, "{primitive:?}");
    assert_eq!(
        std::mem::discriminant(&own[0]),
        std::mem::discriminant(&primitive[0]),
        "{own:?} {primitive:?}"
    );
    Ok(())
}

/// What the claim takes is written, and the read by the claim answers it. Of
/// several claims one that takes it is enough.
#[dialog_common::test]
async fn it_writes_what_a_claim_takes() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(&held()).await?;
    for (the, is, select, row) in [
        (
            ":xyz.c/t",
            r#""x""#,
            "(select (?e :c/t ?x))",
            r#"(c:1 :c/t "x")"#,
        ),
        (":xyz.c/n", "7", "(select (?e :c/n ?x))", "(c:1 :c/n 7)"),
        (
            ":xyz.c/r",
            r#"{:x "x"}"#,
            "(select (?e :c/r {:x ?x}))",
            r#"(c:1 :c/r {:x "x"})"#,
        ),
        (":xyz.c/e", ":hi", "(select (?e :c/e ?x))", "(c:1 :c/e :hi)"),
        (
            ":xyz.c/two",
            r#""x""#,
            "(select (?e :c/two ?x))",
            r#"(c:1 :c/two "x")"#,
        ),
        (
            ":xyz.c/two",
            "9",
            "(select (?e :c/deux ?x))",
            "(c:1 :c/deux 9)",
        ),
        (
            ":xyz.c/any",
            "true",
            "(select (?e :c/any ?x))",
            "(c:1 :c/any true)",
        ),
    ] {
        let text = wrote(the, is);
        let (_, said) = notebook.submit(&text).await?;
        assert!(said.is_empty(), "{text}: {said:?}");
        assert_eq!(rows(&mut notebook, select).await?, [row], "{text}");
    }
    // A relation no claim names takes any value.
    notebook.submit(&wrote(":xyz.c/none", "7")).await?;
    let none = "(select (_ claim-one {:the :xyz.c/none :of ?e :is ?x}))";
    assert_eq!(rows(&mut notebook, none).await?.len(), 1);
    // A variable read as the claim's type is concluded.
    let text = rule(
        "induce",
        &premise(":xyz.c/any", "(text ?x)"),
        "(:memory claim-one {:the :xyz.c/t :of ?e :is ?x})",
    );
    notebook.submit(&text).await?;
    notebook.submit(r#"(assert (c:3 :c/any "y"))"#).await?;
    assert_eq!(
        rows(&mut notebook, "(select (c:3 :c/t ?x))").await?,
        [r#"(c:3 :c/t "y")"#]
    );
    Ok(())
}

/// A fact stored against its claim, by an older release or a peer, is taken
/// back in the primitive form, whatever its type.
#[dialog_common::test]
async fn it_retracts_a_value_the_claim_does_not_take() -> Result<()> {
    let mut opened = Notebook::open_branches(&["main", "other"]).await?;
    let (mut other, mut main) = (opened.remove(1), opened.remove(0));
    main.submit(&held()).await?;
    other.submit(&wrote(":xyz.c/t", "7")).await?;
    main.branch
        .pull(Download::MinimalRanges)
        .from(&other.branch)
        .perform(&main.operator)
        .await?;
    let raw = "(select (_ claim-one {:the :xyz.c/t :of ?e :is ?x}))";
    assert_eq!(rows(&mut main, raw).await?.len(), 1);
    main.submit("(retract (:memory claim-one {:the :xyz.c/t :of c:1 :is 7}))")
        .await?;
    assert_eq!(rows(&mut main, raw).await?, Vec::<String>::new());
    Ok(())
}

/// A rule that concludes what this replica's claim does not take, written by
/// a peer that holds no such claim, is not refused here: it arrives and runs
/// as it did, a read by the claim passes over what it concludes, and what the
/// replica writes itself lands.
#[dialog_common::test]
async fn it_runs_a_peers_rule_that_concludes_against_the_claim() -> Result<()> {
    let mut opened = Notebook::open_branches(&["main", "other"]).await?;
    let (mut other, mut main) = (opened.remove(1), opened.remove(0));
    main.submit(&held()).await?;
    main.submit("(assert (c:1 :c/n 7))").await?;
    main.submit(r#"(assert (c:2 :c/t "x"))"#).await?;
    let text = rule(
        "deduce",
        &premise(":xyz.c/n", "?x"),
        "(_ claim-one {:the :xyz.c/t :of ?e :is ?x})",
    );
    assert!(
        matches!(refusals(&held(), &text)?.as_slice(), [Error::Mistyped(_)]),
        "refused to an author who holds the claim"
    );
    other.submit(&text).await?;
    main.branch
        .pull(Download::MinimalRanges)
        .from(&other.branch)
        .perform(&main.operator)
        .await?;
    let by_claim = "(select (?e :c/t ?x))";
    assert_eq!(rows(&mut main, by_claim).await?, [r#"(c:2 :c/t "x")"#]);
    let raw = "(select (_ claim-one {:the :xyz.c/t :of ?e :is ?x}))";
    assert_eq!(rows(&mut main, raw).await?.len(), 2, "the peer's rule runs");
    main.submit(r#"(assert (c:3 :c/t "y"))"#).await?;
    assert_eq!(
        rows(&mut main, by_claim).await?,
        [r#"(c:2 :c/t "x")"#, r#"(c:3 :c/t "y")"#]
    );
    Ok(())
}

/// A rule taken in the relation's own names is the same rule in the primitive
/// form, and is taken there.
#[dialog_common::test]
fn it_takes_the_primitive_form_of_a_rule_it_takes() -> Result<()> {
    let held = held();
    for (own, primitive) in [
        (
            "(induce {:when #{(?e :c/any ?x)} :assert #{(?e :c/t ?x)}})",
            rule(
                "induce",
                &premise(":xyz.c/any", "(text ?x)"),
                "(:memory claim-one {:the :xyz.c/t :of ?e :is ?x})",
            ),
        ),
        (
            "(induce {:when #{(?e :c/n ?x)} :assert #{(?e :c/any ?x)}})",
            rule(
                "induce",
                &premise(":xyz.c/n", "(natural ?x)"),
                "(:memory claim-one {:the :xyz.c/any :of ?e :is ?x})",
            ),
        ),
    ] {
        assert_eq!(rules(&held, own)?, rules(&held, &primitive)?, "{own}");
    }
    Ok(())
}

/// An entry of a collection whose attribute has a claim of its own is of both
/// claims, by its whole attribute and by its key alike: what either takes is
/// written and read by that one, and what neither takes is refused.
#[dialog_common::test]
async fn it_asks_the_claims_of_an_entry_and_of_its_collection() -> Result<()> {
    let held =
        r#"(concept :k/a :the xyz.c.k/a :as text)(concept :c/k :the xyz.c.k :as {text natural})"#;
    for the in [":xyz.c.k/a", r#"{:domain :xyz.c.k :name "a"}"#] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(held).await?;
        let neither = wrote(the, "true");
        let found = refusals(held, &neither)?;
        assert!(
            matches!(found.as_slice(), [Error::Unfitting(..)]),
            "{neither}: {found:?}"
        );
        for (is, select, row) in [
            (r#""x""#, "(select (?e :k/a ?x))", r#"(c:1 :k/a "x")"#),
            (
                "7",
                r#"(select (?e :c/k {"a" ?x}))"#,
                r#"(c:1 :c/k {"a" 7})"#,
            ),
        ] {
            let text = wrote(the, is);
            notebook.submit(&text).await?;
            assert_eq!(rows(&mut notebook, select).await?, [row], "{text}");
        }
    }
    Ok(())
}

/// A rule whose premise is in a relation's own name is not in the form it is
/// stored in, so its write in the primitive form gets the verdict of the one
/// in the relation's own name, whatever type is read and whatever is written.
#[dialog_common::test]
fn it_judges_a_write_beside_a_named_read_as_in_the_own_name() -> Result<()> {
    let types = [
        "any",
        "text",
        "natural",
        "integer",
        "entity",
        "keyword",
        "#[:lo :hi]",
        "#[:lo :mid]",
        "{:x text}",
        "{:x natural}",
    ];
    let mut taken = 0;
    for read in types {
        for write in types {
            let claims = format!(
                "(concept :c/a :the xyz.c/a :as {read})(concept :c/b :the xyz.c/b :as {write})"
            );
            for (kind, layer) in [("induce", ":memory"), ("deduce", "_")] {
                let head = format!("({layer} claim-one {{:the :xyz.c/b :of ?e :is ?x}})");
                let own = refusals(&claims, &rule(kind, "(?e :c/a ?x)", "(?e :c/b ?x)"))?;
                let primitive = refusals(&claims, &rule(kind, "(?e :c/a ?x)", &head))?;
                let said = |errors: &[Error]| -> Vec<_> {
                    errors.iter().map(std::mem::discriminant).collect()
                };
                assert_eq!(
                    said(&own),
                    said(&primitive),
                    "{kind}, {read} into {write}: {own:?} {primitive:?}"
                );
                taken += usize::from(own.is_empty());
            }
        }
    }
    assert!((1..200).contains(&taken), "{taken} taken");
    Ok(())
}

/// Read as any value by a rule in the primitive form throughout, a variable is
/// refused of every type but `any`, a record as a word, and is taken where the
/// claim of what is read says that type.
#[dialog_common::test]
fn it_refuses_a_primitive_read_of_any_into_every_type() -> Result<()> {
    let write = "claim-one {:the :xyz.c/b :of ?e :is ?x})";
    for target in [
        "text",
        "natural",
        "boolean",
        "entity",
        "keyword",
        "#[:lo :hi]",
        "{:x text}",
        "{:x natural :y (option text)}",
        "{:x #[:lo :hi]}",
    ] {
        for (kind, layer) in [("induce", ":memory"), ("deduce", "_")] {
            let text = rule(
                kind,
                "(_ claim-one {:the :xyz.c/a :of ?e :is ?x})",
                &format!("({layer} {write}"),
            );
            let claims = |read: &str| {
                format!(
                    "(concept :c/a :the xyz.c/a :as {read})(concept :c/b :the xyz.c/b :as {target})"
                )
            };
            let found = refusals(&claims("any"), &text)?;
            assert!(
                matches!(found.as_slice(), [Error::Mistyped(_)]),
                "{text} into {target}: {found:?}"
            );
            let found = refusals(&claims(target), &text)?;
            assert!(found.is_empty(), "{text} of {target}: {found:?}");
        }
    }
    Ok(())
}
