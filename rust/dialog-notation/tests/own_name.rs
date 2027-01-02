//! A concept over the relation of its own name: `{:left ?n}` under `:k/n`
//! from what `:k/n` holds. What it answers is read by it again, a level
//! deeper each time, so saving it is refused and says to use another name
//! (#1563).
//!
//! A cycle through an absence test that makes no value deeper is refused as
//! one, which `closes_cycle.rs` tests.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

#[path = "support/session.rs"]
mod session;
use session::Notebook;

use anyhow::Result;

const CLAIM: &str = "(concept :k/n :the app.k/n :as any)\n(assert (t:1 :k/n 3))";
const HELD: &str = "(select (?t :k/n ?v))";

/// Submit `texts` in turn, and expect the last refused for putting what is
/// read of `relation` in a value of it again, with `:k/n` answered as
/// before.
async fn refused(texts: &[&str], relation: &str) -> Result<()> {
    refused_concluding(texts, &[relation], relation).await
}

/// [`refused`] for a rule that concludes one of `concluding`: of several
/// rules of the cycle saved together, the first by identity.
async fn refused_concluding(texts: &[&str], concluding: &[&str], relation: &str) -> Result<()> {
    let (last, before) = texts.split_last().expect("a text");
    let mut book = Notebook::open().await?;
    for text in before {
        book.submit(text).await?;
    }
    let answers = book.submit(HELD).await?.0;
    // Not `submit`: a commit that refuses a rule, for whatever reason, names
    // it by its identity, which the author did not write.
    let refused = match book.submitted(last).await {
        Ok(answer) => panic!("{last} is refused: {answer:?}"),
        Err(refused) => format!("{refused:#}"),
    };
    let named = |concluded: &&str| {
        refused.contains(&format!(
            "deepens: concluding {concluded} puts what is read of {relation} in a value of \
             {relation} again"
        ))
    };
    assert!(
        concluding.iter().any(named) && refused.contains("another name"),
        "{refused}"
    );
    let (rows, said) = book.submit(HELD).await?;
    assert_eq!(rows, answers, "{last}: nothing is written");
    assert!(said.is_empty(), "{last}: {said:?}");
    Ok(())
}

/// Written after its claim, whatever else it reads or holds, and as a
/// deduction.
#[dialog_common::test]
async fn it_refuses_a_concept_over_the_relation_of_its_name() -> Result<()> {
    let other = "(concept :k/o :the app.k/o :as integer)\n(assert (t:1 :k/o 4))";
    let up = "(concept :k/up :the app.k/up :as entity)\n(assert (t:2 :k/up t:1))";
    for definition in [
        "(rule (deduce (?t :k/n {:left ?n})) (?t :k/n ?n))",
        "(rule (deduce (?t :k/n {:left ?n})) (?t :k/n ?n))",
        "(rule (deduce (?t :k/n [?n])) (?t :k/n ?n))",
        "(rule (deduce (?t :k/n {:left ?n :right ?o})) (?t :k/o ?o) (?t :k/n ?n))",
        "(rule (deduce (?t :k/n {:left ?n :right ?o})) (?t :k/n ?n) (?t :k/o ?o))",
        "(rule (deduce (?t :k/n {:left ?n})) (?t :k/up ?u) (?u :k/n ?n))",
        // Read if it is there.
        "(rule (deduce (?t :k/n {:left (option ?n)})) (?t :k/up ?u) (?t :k/n (option ?n)))",
    ] {
        refused(&[CLAIM, other, up, definition], "app.k/n").await?;
    }
    Ok(())
}

/// Through a second concept, saved before it or with it.
#[dialog_common::test]
async fn it_refuses_one_through_another_concept() -> Result<()> {
    let second = "(concept :k/m :the concept.k/m :as {:v any}) (rule (deduce (?t :k/m {:v ?n})) (?t :k/n ?n))";
    let own = "(rule (deduce (?t :k/n {:left ?n})) (?t :k/m {:v ?n}))";
    refused(&[CLAIM, second, own], "app.k/n").await?;
    let together = format!("{second}\n{own}");
    refused_concluding(&[CLAIM, &together], &["app.k/n", "concept.k/m"], "app.k/n").await
}

/// Of three rules, whichever is saved last of those that close the cycle,
/// also where one of them is on a cycle that is broken already.
#[dialog_common::test]
async fn it_refuses_one_in_every_order_of_saving() -> Result<()> {
    let claims = "(concept :k/y :the app.k/y :as any)\n(concept :k/z :the app.k/z :as any)";
    let rules = [
        "(rule (deduce (?t :k/z {:left ?v})) (?t :k/y {:left {:left ?v}}))",
        "(rule (deduce (?t :k/y {:left ?v})) (?t :k/z {:left ?v}))",
        "(rule (deduce (?t :k/z {:left {:left ?v}})) (?t :k/y ?v))",
    ];
    for order in [
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ] {
        let mut book = Notebook::open().await?;
        book.submit(claims).await?;
        let mut refused = Vec::new();
        for at in order {
            if let Err(error) = book.submitted(rules[at]).await {
                refused.push(format!("{error:#}"));
            }
        }
        assert!(
            matches!(&refused[..], [one] if one.contains("deepens: ")),
            "{order:?}: {refused:?}"
        );
    }
    Ok(())
}

/// Of a member it wraps again.
#[dialog_common::test]
async fn it_refuses_one_that_wraps_its_own_member() -> Result<()> {
    let base = "(concept :k/n :the concept.k/n :as any)\n(concept :k/o :the app.k/o :as integer)\n(assert (t:1 :k/o 4))\n\
                (concept :concept-k/n :the concept.k/n :as {:left any})
                (rule (deduce (?t :concept-k/n {:left ?n})) (?t :k/o ?n))";
    let own = "(concept :concept-k/n :the concept.k/n :as {:left any}) (rule (deduce (?t :concept-k/n {:left {:left ?n}})) (?t :concept-k/n {:left ?n}))";
    refused(&[base, own], "concept.k/n").await
}

/// What the refusal says to write is saved and answers: the claim, or the
/// concept, under another name.
#[dialog_common::test]
async fn it_takes_the_concept_under_another_name() -> Result<()> {
    for (texts, ask, answer) in [
        (
            [
                "(concept :k/c :the app.k/n :as any)\n(assert (t:1 :k/c 3))",
                "(concept :app-k/m :the app.k/m :as {:left any}) (rule (deduce (?t :app-k/m {:left ?n})) (?t :k/c ?n))",
            ],
            "(select (?t :app-k/m ?v))",
            "(t:1 :app-k/m {:left 3})",
        ),
        (
            [
                CLAIM,
                "(concept :app-k/c :the app.k/c :as {:left any}) (rule (deduce (?t :app-k/c {:left ?n})) (?t :k/n ?n))",
            ],
            "(select (?t :app-k/c ?v))",
            "(t:1 :app-k/c {:left 3})",
        ),
    ] {
        let mut book = Notebook::open().await?;
        for text in texts {
            book.submit(text).await?;
        }
        let (rows, said) = book.submit(ask).await?;
        assert_eq!(rows, [answer]);
        assert!(said.is_empty(), "{said:?}");
    }
    Ok(())
}

/// Two rules that wrap a value and take it out again put it no deeper, nor
/// does one whose value facts of another relation hold, or one that does on
/// another loop than the one that tests for absence. The first two decide on
/// the value they read, by what they take apart or compare, where the cycle
/// makes another. Each closes a cycle through an absence test, and is refused
/// for that alone. A concept over a relation of many values reads no absence,
/// and is saved.
#[dialog_common::test]
async fn it_refuses_as_deepening_only_what_puts_a_value_deeper() -> Result<()> {
    for texts in [
        &[
            "(concept :k/a :the app.k/a :as any)\n(concept :k/b :the app.k/b :as any)\n\
             (concept :k/s :the app.k/s :as any)\n(assert (t:1 :k/s 3))\n\
             (rule (deduce (?t :k/a ?v)) (?t :k/s ?v))",
            "(rule (deduce (?t :k/b {:w ?v})) (?t :k/a ?v))",
            "(rule (deduce (?t :k/a ?v)) (?t :k/b {:w ?v}))",
        ][..],
        &[
            CLAIM,
            "(concept :k/i :the app.k/i :as integer)",
            "(rule (deduce (?t :k/n {:left ?n})) (?t :k/n ?n) (?t :k/i ?n))",
        ],
        &[
            "(concept :k/s :the app.k/s :as any)\n(concept :k/i :the app.k/i :as integer)\n\
             (concept :k/q :the app.k/q :as any)",
            "(rule (deduce (?t :k/s* {:b {:c ?x}})) (?t :k/s* {:a ?x}))",
            "(rule (deduce (?t :k/i 1)) (?t :k/s* _))",
            "(rule (deduce (?t :k/s* {:z 1})) (?t :k/q ?q) (unless (?t :k/i 1)))",
        ],
    ] {
        let (last, before) = texts.split_last().expect("a text");
        let mut book = Notebook::open().await?;
        for text in before {
            book.submit(text).await?;
        }
        let refused = book
            .submitted(last)
            .await
            .map_err(|error| format!("{error:#}"));
        assert!(
            matches!(&refused, Err(said) if said.contains("closes-cycle: ")),
            "{last}: {refused:?}"
        );
    }

    let mut book = Notebook::open().await?;
    book.submit("(concept :k/n :the app.k/n :as any)\n(assert (t:1 :k/n* 3))")
        .await?;
    book.submit("(rule (deduce (?t :k/n* {:left ?n})) (?t :k/n* ?n))")
        .await?;
    Ok(())
}

/// A concept that reads the member it concludes makes no value deeper: it is
/// saved and answers what the relation of its name holds, whatever the type
/// that is claimed for it, and no rule is set aside.
#[dialog_common::test]
async fn it_takes_a_concept_that_reads_the_member_it_concludes() -> Result<()> {
    let concept = "(rule (deduce (?t :k/n {:left ?n})) (?t :k/n {:left ?n}))";
    for (kind, value) in [
        ("any", "3"),
        ("any", "{:left 3}"),
        ("{:left integer}", "{:left 3}"),
        ("{:left any}", "{:left 3}"),
    ] {
        for together in [false, true] {
            let claim = format!("(concept :k/n :the app.k/n :as {kind})");
            let mut notebook = Notebook::open().await?;
            // The fact is written before the name is a concept's, which
            // nothing writes.
            notebook.submit(&claim).await?;
            let fact = format!("(assert (t:1 :k/n {value}))");
            notebook.submit(&fact).await?;
            let saved = match together {
                true => format!("{claim}\n{concept}"),
                false => concept.to_string(),
            };
            notebook.submit(&saved).await?;
            let (rows, _) = notebook.submit("(select (?t :k/n ?v))").await?;
            assert_eq!(rows, [format!("(t:1 :k/n {value})")], "{claim} {together}");
            let errors = "(concept :rule/error :the dialog.rule/error :as text)";
            notebook.submit(errors).await?;
            let (errors, _) = notebook.submit("(select (?r :rule/error* ?e))").await?;
            assert!(errors.is_empty(), "{claim} {together}: {errors:?}");
        }
    }
    Ok(())
}
