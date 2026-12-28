//! What a claim takes is what a read by it answers (#1887): a value of
//! several parts, a tuple, a list, a map or a set, is no value of a type a
//! word names, in whatever way it is written.

use anyhow::Result;
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Error};
use dialog_repository::Download;

#[path = "support/session.rs"]
mod session;

use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// The types that hold one thing.
const SIMPLE: [&str; 7] = [
    "text",
    "natural",
    "boolean",
    "entity",
    "keyword",
    "bytes",
    "[:lo :hi]",
];

/// Values of several parts.
const PARTS: [&str; 7] = ["[1 2]", "[]", "'(1 2)", "{:k 1}", "{}", "#{1 2}", "#{}"];

fn claims(star: &str, kind: &str) -> String {
    format!(
        "(concept :c/go :the xyz.c/go :as natural) (concept :c/v{star} :the xyz.c/v :as {kind})"
    )
}

/// The ways to write `value` in the relation's own name.
fn ways(star: &str, value: &str) -> [String; 4] {
    [
        format!("(assert (c:1 :c/v{star} {value}))"),
        format!("(rule (deduce (?e :c/v{star} {value})) (?e :c/go _))"),
        format!("(induce {{:when #{{(?e :c/go _)}} :assert #{{(?e :c/v{star} {value})}}}})"),
        format!("(rule (?e :c/go _) (assert (?e :c/v{star} {value})))"),
    ]
}

fn refusals(text: &str) -> Result<Vec<Error>> {
    Ok(check(&Analyzer::new()?, text)
        .refusals()
        .filter_map(|diagnostic| diagnostic.refusal.clone())
        .collect())
}

/// Each way of writing one is refused, as `Refused` of a relation with one
/// claim, and the document writes nothing, the good write beside it included.
#[dialog_common::test]
async fn it_refuses_a_value_of_several_parts_where_one_stands() -> Result<()> {
    for kind in SIMPLE {
        for star in ["", "*"] {
            let claims = claims(star, kind);
            for value in PARTS {
                for write in ways(star, value) {
                    let found = refusals(&format!("{claims} {write}"))?;
                    assert!(
                        matches!(found.as_slice(), [Error::Refused(_)]),
                        "{kind}{star}: {write}: {found:?}"
                    );
                }
            }
        }
    }
    let mut notebook = Notebook::open().await?;
    notebook.submit(&claims("", "natural")).await?;
    for value in PARTS {
        for write in ways("", value) {
            let submitted = notebook
                .submit(&format!("(assert (c:2 :c/go 1)) {write}"))
                .await
                .map_err(|error| error.downcast::<Error>());
            assert!(
                matches!(&submitted, Err(Ok(Error::Refused(_)))),
                "{write}: {submitted:?}"
            );
        }
    }
    for select in [
        "(select (?e :c/go ?x))",
        "(select (_ claim-one {:the :xyz.c/v :of ?e :is ?x}))",
    ] {
        assert_eq!(notebook.submit(select).await?.0, Vec::<String>::new());
    }
    Ok(())
}

/// So is one in a member of a record, and one that no claim of several takes.
/// A read that takes one apart is refused too: only a value the claim does not
/// take would match it.
#[dialog_common::test]
fn it_refuses_one_in_a_member_and_under_several_claims() -> Result<()> {
    for value in PARTS {
        let member = format!("{{:x {value}}}");
        for write in ways("", &member) {
            let found = refusals(&format!("{} {write}", claims("", "{:x natural}")))?;
            assert!(
                matches!(found.as_slice(), [Error::Refused(_)]),
                "{write}: {found:?}"
            );
        }
        let two = format!(
            "{} (concept :c/v :the xyz.c/w :as text)",
            claims("", "natural")
        );
        for write in ways("", value) {
            let found = refusals(&format!("{two} {write}"))?;
            assert!(
                matches!(found.as_slice(), [Error::Unfitting(..)]),
                "{write}: {found:?}"
            );
        }
    }
    let found = refusals(&format!(
        "{} (select (?e :c/v [?a ?b]))",
        claims("", "natural")
    ))?;
    assert!(matches!(found.as_slice(), [Error::Refused(_)]), "{found:?}");
    Ok(())
}

/// A claim of `any` takes each and answers it, and so does one of several
/// claims that is of `any`.
#[dialog_common::test]
async fn it_takes_one_by_a_claim_of_any() -> Result<()> {
    for value in PARTS {
        for more in ["", "(concept :c/v :the xyz.c/w :as natural)"] {
            let mut notebook = Notebook::open().await?;
            let claims = format!("{} {more}", claims("", "any"));
            notebook
                .submit(&format!("{claims} (assert (c:1 :c/v {value}))"))
                .await?;
            let raw = "(select (_ claim-one {:the :xyz.c/v :of ?e :is ?x}))";
            assert_eq!(notebook.submit(raw).await?.0.len(), 1, "{value} {more}");
        }
    }
    Ok(())
}

/// One that a peer stored under its own claim of `any` arrives, is no match
/// of a read by ours, and stops no other fact.
#[dialog_common::test]
async fn it_passes_over_one_that_a_peer_stored() -> Result<()> {
    for value in PARTS {
        let mut opened = Notebook::open_branches(&["main", "other"]).await?;
        let (mut other, mut main) = (opened.remove(1), opened.remove(0));
        main.submit(&claims("", "natural")).await?;
        main.submit("(assert (c:2 :c/v 7))").await?;
        other
            .submit(&format!(
                "{} (assert (c:1 :c/v {value}))",
                claims("", "any")
            ))
            .await?;
        main.branch
            .pull(Download::MinimalRanges)
            .from(&other.branch)
            .perform(&main.operator)
            .await?;
        let raw = "(select (_ claim-one {:the :xyz.c/v :of ?e :is ?x}))";
        assert_eq!(main.submit(raw).await?.0.len(), 2, "{value}");
        let read = "(select (?e :c/v ?x))";
        assert_eq!(main.submit(read).await?.0, ["(c:2 :c/v 7)"], "{value}");
        main.submit("(assert (c:3 :c/v 8))").await?;
        assert_eq!(main.submit(read).await?.0.len(), 2, "{value}");
    }
    Ok(())
}
