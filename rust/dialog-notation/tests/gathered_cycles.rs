//! A rule that gathers what it concludes, round a cycle: refused where it is
//! written, and set aside where two replicas close the cycle between them. What
//! is said of it names what the author wrote, never the step the engine works a
//! gather out by.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_repository::Download;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = "(concept :c/name :the app.c/name :as text)
    (concept :c/tag :the app.c/tag :as text)
    (concept :c/size :the app.c/size :as natural)
    (concept :c/all :the app.c/size :as any)
    (concept :rule/quarantined :the dialog.rule/quarantined :as entity)";

const FACTS: &str = r#"(assert (id:1 :c/name "one")) (assert (id:1 :c/tag* "a"))
    (assert (id:2 :c/name "two"))"#;

/// Rules that gather the tags, each another way.
const GATHERING: [&str; 3] = [
    "(rule (deduce (?a :c/size (count ?t))) (?a :c/name _) (?a :c/tag* ?t))",
    "(rule (deduce (?a :c/all (distinct ?t))) (?a :c/name _) (?a :c/tag* ?t))",
    "(rule (deduce (?a :c/all {:last (max ?t)})) (?a :c/tag* ?t))",
];

/// Concludes a tag of what the others gather the tags into.
const TAGGED: &str = r#"(rule (deduce (?a :c/tag* "sized")) (?a :c/all _))"#;

#[dialog_common::test]
async fn it_says_a_cycle_gathers_what_its_author_named() -> Result<()> {
    for gathering in GATHERING {
        for [first, then] in [[gathering, TAGGED], [TAGGED, gathering]] {
            let mut notebook = Notebook::open().await?;
            notebook.submit(CLAIMS).await?;
            notebook.submit(first).await?;
            let refused = notebook.submitted(then).await.map(|_| ()).unwrap_err();
            let said = format!("{refused:#}");
            assert!(
                said.contains(
                    "closes a cycle through app.c/size app.c/tag, a rule of which gathers all of \
                     app.c/tag:"
                ),
                "{first} {then}: {said}"
            );
        }
    }
    Ok(())
}

/// Each replica writes one rule of the cycle, which alone closes none. Where
/// they meet, one rule either wrote is set aside and reported, and what no rule
/// of the cycle concludes is answered as before.
#[dialog_common::test]
async fn it_sets_aside_a_rule_of_a_gathering_cycle_two_replicas_close() -> Result<()> {
    for gathering in GATHERING {
        for [theirs, ours] in [[gathering, TAGGED], [TAGGED, gathering]] {
            let (mut one, mut other) = Notebook::open_two().await?;
            one.submit(CLAIMS).await?;
            one.submit(FACTS).await?;
            one.submit(theirs).await?;
            other.submit(CLAIMS).await?;
            other.submit(ours).await?;
            let upstream = other.branch.set_upstream(&one.branch);
            upstream.perform(&other.operator).await?;
            let pull = other.branch.pull(Download::MinimalRanges);
            pull.perform(&other.operator).await?;

            let (aside, _) = other
                .submitted("(select (?r :rule/quarantined* ?c))")
                .await?;
            let [aside] = &aside[..] else {
                anyhow::bail!("{theirs} {ours}: {aside:?}");
            };
            // The one pulled closes the cycle here.
            let concluded = match theirs == TAGGED {
                true => "on:app.c/tag",
                false => "on:app.c/size",
            };
            assert!(aside.ends_with(&format!(" {concluded})")), "{aside}");
            let (tags, said) = other.submitted("(select (?a :c/tag* ?t))").await?;
            assert_eq!(tags, [r#"(id:1 :c/tag* "a")"#], "{theirs} {ours}");
            let [said] = &said[..] else {
                anyhow::bail!("{theirs} {ours}: {said:?}");
            };
            assert!(
                said.message.contains(" through app.c/size app.c/tag with"),
                "{}",
                said.message
            );
            let named = other.submitted("(select (?a :c/name ?n))").await?.0;
            assert_eq!(named.len(), 2, "{theirs} {ours}");
        }
    }
    Ok(())
}
