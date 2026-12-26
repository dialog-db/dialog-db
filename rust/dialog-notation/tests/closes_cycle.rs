//! A document whose rules close a cycle through an absence test is refused,
//! naming the relations of the cycle, and nothing of it is written (#1638).

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

#[path = "support/session.rs"]
mod session;
use session::Notebook;

use anyhow::Result;
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, ApplyError, apply};
use dialog_repository::{CommitError, RuleError};

/// Submit `texts` in turn, and expect the last refused for a cycle through
/// each of `relations`, with `asked` answered as before.
async fn refused(texts: &[&str], asked: &str, relations: &[&str]) -> Result<()> {
    let (last, before) = texts.split_last().expect("a text");
    let mut book = Notebook::open().await?;
    for text in before {
        book.submit(text).await?;
    }
    let answers = book.submit(asked).await?.0;
    let refused = match book.submitted(last).await {
        Ok(answer) => panic!("{last} is refused: {answer:?}"),
        Err(refused) => format!("{refused:#}"),
    };
    assert!(refused.contains("closes-cycle: "), "{last}: {refused}");
    for relation in relations {
        assert!(refused.contains(relation), "{last}: {relation}: {refused}");
    }
    let (rows, said) = book.submit(asked).await?;
    assert_eq!(rows, answers, "{last}: nothing is written");
    assert!(said.is_empty(), "{last}: {said:?}");
    Ok(())
}

const FLAGS: &str = "(claim (:t/base boolean) :app.t/base)\n\
                     (claim (:t/p boolean) :app.t/p)\n\
                     (claim (:t/q boolean) :app.t/q)\n\
                     (assert (t:1 :t/base true))";
const ASKED: &str = "(select (?t :t/p ?v))";

/// Two rules, the one unless the other, in both orders and in one document.
#[dialog_common::test]
async fn it_refuses_a_loop_through_unless() -> Result<()> {
    let one = "(deduce (?t :t/p true) (?t :t/base true) (unless (?t :t/q true)))";
    let other = "(deduce (?t :t/q true) (?t :t/p ?v))";
    let on = ["app.t/p", "app.t/q"];
    refused(&[FLAGS, one, other], ASKED, &on).await?;
    refused(&[FLAGS, other, one], ASKED, &on).await?;
    refused(&[FLAGS, &format!("{one}\n{other}")], ASKED, &on).await
}

/// No `unless` is written: `:t/done` holds one value, and the loop reads it
/// at one. With many the same rules are no such loop, and answer.
#[dialog_common::test]
async fn it_refuses_a_loop_through_one_value_read_at_a_constant() -> Result<()> {
    let claims = |done: &str| {
        format!(
            "(claim ({done} boolean) :demo.t/done)\n\
             (claim (:t/drop boolean) :demo.t/drop)\n\
             (claim (:t/over* boolean) :demo.t/over)\n\
             (assert (t:1 {name} true))\n(assert (t:2 :t/drop true))",
            name = done
        )
    };
    let rules = |done: &str| {
        format!(
            "(deduce (?t :t/over* true) (?t {done} true))\n\
             (deduce (?t :t/over* true) (?t :t/drop true))\n\
             (deduce (?t {done} true) (?t :t/over* true))"
        )
    };
    let asked = "(select (?t :t/done ?v))";
    let on = ["demo.t/done", "demo.t/over"];
    refused(&[&claims(":t/done"), &rules(":t/done")], asked, &on).await?;

    let mut book = Notebook::open().await?;
    book.submit(&claims(":t/done*")).await?;
    book.submit(&rules(":t/done*")).await?;
    let (rows, said) = book.submit("(select (?t :t/done* true))").await?;
    assert!(said.is_empty(), "{said:?}");
    for document in ["t:1", "t:2"] {
        assert!(format!("{rows:?}").contains(document), "{rows:?}");
    }
    Ok(())
}

const NUMBERS: &str = "(claim (:t/base natural) :app.t/base)\n\
                       (claim (:t/p natural) :app.t/p)\n\
                       (claim (:t/q* natural) :app.t/q)\n\
                       (assert (t:1 :t/base 1))";

/// A read of what the loop concludes if it is there.
#[dialog_common::test]
async fn it_refuses_a_loop_through_an_optional_read() -> Result<()> {
    let one = "(deduce (?t :t/q* ?v) (?t :t/base _) (?t :t/p (option ?u)) \
               ({:source ?u :fallback 0} coalesce ?v))";
    let other = "(deduce (?t :t/p (count ?v)) (?t :t/q* ?v))";
    refused(&[NUMBERS, one, other], ASKED, &["app.t/p", "app.t/q"]).await
}

/// A fold over what the loop concludes.
#[dialog_common::test]
async fn it_refuses_a_loop_through_a_fold() -> Result<()> {
    let one = "(deduce (?t :t/p (count ?v)) (?t :t/q* ?v))";
    let other = "(deduce (?t :t/q* ?v) (?t :t/p ?v))";
    refused(&[NUMBERS, one, other], ASKED, &["app.t/p", "app.t/q"]).await
}

/// The refusal is told with where the rule that closes the loop is written,
/// so an author who sent several forms knows which one.
#[dialog_common::test]
async fn it_says_where_the_rule_is_that_closes_the_loop() -> Result<()> {
    let book = Notebook::open().await?;
    let mut analyzer = Analyzer::new()?;
    let one = "(deduce (?t :t/p true) (?t :t/base true) (unless (?t :t/q true)))";
    for text in [FLAGS, one] {
        let checked = check(&analyzer, text);
        apply(&mut analyzer, &book.branch, &checked, &book.operator).await?;
    }
    let text = "(assert (t:2 :t/base true))\n\n  (deduce (?t :t/q true) (?t :t/p ?v))";
    let checked = check(&analyzer, text);
    let before = book.branch.revision();
    let refused = apply(&mut analyzer, &book.branch, &checked, &book.operator)
        .await
        .expect_err("it closes a loop");
    assert!(
        matches!(
            &refused,
            ApplyError::Commit(CommitError::InvalidRule {
                reason: RuleError::Closes { .. },
                ..
            })
        ),
        "{refused:?}"
    );
    let place = refused.place(&checked).expect("it is written there");
    assert_eq!((place.start.line, place.start.column), (2, 2));
    assert_eq!(book.branch.revision(), before, "nothing is written");
    Ok(())
}
