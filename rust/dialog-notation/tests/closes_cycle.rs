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

const FLAGS: &str = "(concept :t/base :the app.t/base :as boolean)\n\
                     (concept :t/p :the app.t/p :as boolean)\n\
                     (concept :t/q :the app.t/q :as boolean)\n\
                     (assert (t:1 :t/base true))";
const ASKED: &str = "(select (?t :t/p ?v))";

/// Two rules, the one unless the other, in both orders and in one document.
#[dialog_common::test]
async fn it_refuses_a_loop_through_unless() -> Result<()> {
    let one = "(rule (deduce (?t :t/p true)) (?t :t/base true) (unless (?t :t/q true)))";
    let other = "(rule (deduce (?t :t/q true)) (?t :t/p ?v))";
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
            "(concept {done} :the demo.t/done :as boolean)\n\
             (concept :t/drop :the demo.t/drop :as boolean)\n\
             (concept :t/over :the demo.t/over :as boolean)\n\
             (assert (t:1 {name} true))\n(assert (t:2 :t/drop true))",
            name = done
        )
    };
    let rules = |done: &str| {
        format!(
            "(rule (deduce (?t :t/over* true)) (?t {done} true))\n\
             (rule (deduce (?t :t/over* true)) (?t :t/drop true))\n\
             (rule (deduce (?t {done} true)) (?t :t/over* true))"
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

const NUMBERS: &str = "(concept :t/base :the app.t/base :as natural)\n\
                       (concept :t/p :the app.t/p :as natural)\n\
                       (concept :t/q :the app.t/q :as natural)\n\
                       (assert (t:1 :t/base 1))";

/// A read of what the loop concludes if it is there.
#[dialog_common::test]
async fn it_refuses_a_loop_through_an_optional_read() -> Result<()> {
    let one = "(rule (deduce (?t :t/q* ?v)) (?t :t/base _) (?t :t/p (option ?u)) \
               ({:source ?u :fallback 0} coalesce ?v))";
    let other = "(rule (deduce (?t :t/p (count ?v))) (?t :t/q* ?v))";
    refused(&[NUMBERS, one, other], ASKED, &["app.t/p", "app.t/q"]).await
}

/// A fold over what the loop concludes.
#[dialog_common::test]
async fn it_refuses_a_loop_through_a_fold() -> Result<()> {
    let one = "(rule (deduce (?t :t/p (count ?v))) (?t :t/q* ?v))";
    let other = "(rule (deduce (?t :t/q* ?v)) (?t :t/p ?v))";
    refused(&[NUMBERS, one, other], ASKED, &["app.t/p", "app.t/q"]).await
}

/// The refusal is told with where the rule that closes the loop is written,
/// so an author who sent several forms knows which one.
#[dialog_common::test]
async fn it_says_where_the_rule_is_that_closes_the_loop() -> Result<()> {
    let book = Notebook::open().await?;
    let mut analyzer = Analyzer::new()?;
    let one = "(rule (deduce (?t :t/p true)) (?t :t/base true) (unless (?t :t/q true)))";
    for text in [FLAGS, one] {
        let checked = check(&analyzer, text);
        apply(&mut analyzer, &book.branch, &checked, &book.operator).await?;
    }
    let text = "(assert (t:2 :t/base true))\n\n  (rule (deduce (?t :t/q true)) (?t :t/p ?v))";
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

/// Four nodes, each beneath the one before it.
const TREE: &str = "(concept :t/up :the app.t/up :as entity)\n\
                    (concept :t/top :the app.t/top :as boolean)\n\
                    (assert (t:1 :t/top true))\n\
                    (assert (t:2 :t/up t:1))\n\
                    (assert (t:3 :t/up t:2))\n\
                    (assert (t:4 :t/up t:3))";

/// The error a book holding `TREE` and `claim` refuses `rules` with.
async fn told(claim: &str, rules: &str) -> Result<String> {
    let mut book = Notebook::open().await?;
    book.submit(TREE).await?;
    book.submit(claim).await?;
    let refused = book.submitted(rules).await.expect_err("it closes a loop");
    Ok(format!("{refused:#}"))
}

/// How many nodes answer `asked` in a book holding `TREE`, `claim` and
/// `rules`, each saved, with nothing reported.
async fn answering(claim: &str, rules: &str, asked: &str) -> Result<usize> {
    let mut book = Notebook::open().await?;
    book.submit(TREE).await?;
    book.submit(claim).await?;
    book.submit(rules).await?;
    let (rows, said) = book.submit(asked).await?;
    assert!(said.is_empty(), "{rules}: {said:?}");
    Ok(rows.len())
}

/// The first cure the error names, for a value computed on the way: claimed
/// to hold several values, the depth of every node answers, and is its own.
#[dialog_common::test]
async fn it_answers_a_depth_once_claimed_to_hold_several_as_the_error_says() -> Result<()> {
    let claim = |depth: &str| format!("(concept {depth} :the app.t/depth :as natural)");
    let rules = |depth: &str| {
        format!(
            "(rule (deduce (?t {depth} 0)) (?t :t/top true))\n\
             (rule (deduce (?t {depth} ?d)) (?t :t/up ?u) (?u {depth} ?p) \
             ({{:of ?p :with 1}} math-sum ?d))"
        )
    };
    let refused = told(&claim(":t/depth"), &rules(":t/depth")).await?;
    let cure = "Claim app.t/depth to hold several values, with `*` after its name";
    assert!(refused.contains(cure), "{refused}");

    let (claim, rules) = (claim(":t/depth*"), rules(":t/depth*"));
    let all = answering(&claim, &rules, "(select (?t :t/depth* ?d))").await?;
    assert_eq!(all, 4);
    for depth in 0..4 {
        let asked = format!(
            "(select (t:{} :t/depth* {depth}) (t:1 :t/top ?v))",
            depth + 1
        );
        assert_eq!(answering(&claim, &rules, &asked).await?, 1, "{asked}");
    }
    Ok(())
}

/// The second, for a value only handed on: read into a variable and
/// concluded, the flag of the top reaches every node beneath it. The first
/// cure does as well.
#[dialog_common::test]
async fn it_answers_a_flag_handed_on_as_the_error_says() -> Result<()> {
    let claim = "(concept :t/hidden :the app.t/hidden :as boolean)";
    let base = "(rule (deduce (?t :t/hidden true)) (?t :t/top true))";
    let deciding =
        format!("{base}\n(rule (deduce (?t :t/hidden true)) (?t :t/up ?u) (?u :t/hidden true))");
    let refused = told(claim, &deciding).await?;
    let cure = "read it into a variable and conclude that variable";
    assert!(refused.contains(cure), "{refused}");

    let handing =
        format!("{base}\n(rule (deduce (?t :t/hidden ?v)) (?t :t/up ?u) (?u :t/hidden ?v))");
    let asked = "(select (?t :t/hidden true))";
    assert_eq!(answering(claim, &handing, asked).await?, 4);

    let several = |text: &str| text.replace(":t/hidden", ":t/hidden*");
    let (claim, rules) = (several(claim), several(&deciding));
    assert_eq!(answering(&claim, &rules, &several(asked)).await?, 4);
    Ok(())
}

/// For an `unless` it says to test for what the loop does not conclude: the
/// flag that is stored in place of the one concluded.
#[dialog_common::test]
async fn it_answers_an_unless_over_what_the_loop_does_not_conclude_as_the_error_says() -> Result<()>
{
    let claims = "(concept :t/p :the app.t/p :as boolean)\n(concept :t/q :the app.t/q :as boolean)";
    let rules = |tested: &str| {
        format!(
            "(rule (deduce (?t :t/p true)) (?t :t/up _) (unless (?t {tested} true)))\n\
             (rule (deduce (?t :t/q true)) (?t :t/p ?v))"
        )
    };
    let refused = told(claims, &rules(":t/q")).await?;
    let cure = "Test there for a relation that no rule of the cycle concludes";
    assert!(refused.contains(cure), "{refused}");
    let asked = "(select (?t :t/q true))";
    assert_eq!(answering(claims, &rules(":t/top"), asked).await?, 3);
    Ok(())
}
