//! A member of a record and an entry of a keyed collection typed
//! `float32` are the class a `float32` field is, on each side: what a
//! rule or a handler writes into one is kept as its nearest `float32`
//! however it was bound, and a number written out read there answers
//! the stored values that read as its nearest `float32`, a peer's
//! unrounded value among them, in a select, a rule's body, `unless` and
//! a view.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = r#"
(claim (:src/f32 float32) :xyz.src/f32)
(claim (:src/n natural) :xyz.src/n)
(claim (:src/f float) :xyz.src/f)
(claim (:x/rec {:a float32 :b text}) :xyz.x/rec)
(claim (:x/keyed {text float32}) :xyz.x.keyed)
(claim (:wide/rec {:a float :b text}) :xyz.x/rec)
(claim (:wide/keyed {text float}) :xyz.x.keyed)
(claim (:hit/a natural) :xyz.hit/a)
(claim (:seen/c any) :xyz.seen/c)
(claim (:app/title text) :xyz.app/title)
(claim (:app/page {:html any}) :xyz.app/page)
(claim (:app/r {:r float32 :t text}) :xyz.app/r)"#;

/// The refusals of `document` checked after [`CLAIMS`], views drawn by
/// the html policies.
fn refusals(document: &str) -> Vec<dialog_notation::Error> {
    let analyzer = dialog_notation::Analyzer::new()
        .expect("an analyzer")
        .with_policies(dialog_html::policies());
    dialog_notation::compiler::check(&analyzer, &format!("{CLAIMS}\n{document}"))
        .refusals()
        .filter_map(|said| said.refusal.clone())
        .collect()
}

/// A notebook holding [`CLAIMS`] and then each of `steps`, none refused.
async fn notebook(steps: &[&str]) -> Result<Notebook> {
    let mut notebook = Notebook::open_with(dialog_html::policies()).await?;
    notebook.submit(CLAIMS).await?;
    for step in steps {
        let (_, said) = notebook.submit(step).await?;
        assert!(
            said.iter().all(|said| said.refusal.is_none()),
            "{step}: {said:?}"
        );
    }
    Ok(notebook)
}

/// The subjects of `rows`, sorted.
fn subjects(rows: &[String]) -> Vec<String> {
    let mut subjects: Vec<String> = rows
        .iter()
        .filter_map(|row| {
            row.trim_start_matches('(')
                .split_whitespace()
                .next()
                .map(str::to_string)
        })
        .collect();
    subjects.sort();
    subjects
}

/// Write `the` of `of` as `is` through the engine's own spelling, as a
/// peer's fact arrives, past the checked claim.
async fn planted(notebook: &Notebook, the: &str, of: &str, is: dialog_query::Value) -> Result<()> {
    let statement = dialog_query::AttributeStatement {
        the: dialog_query::attribute::Relation::from(dialog_corpus::Relation::try_from(
            the.to_string(),
        )?),
        of: of.parse::<dialog_query::Entity>()?,
        is,
        cardinality: Some(dialog_query::Cardinality::One),
    };
    notebook
        .branch
        .transact(|transaction| {
            let statement = statement.clone();
            async move { Ok::<_, dialog_repository::CommitError>(transaction.assert(statement)) }
        })
        .perform(&notebook.operator)
        .await?;
    notebook.branch.refresh(&notebook.operator).await?;
    Ok(())
}

/// The record `{:a a :b "t"}` as a peer stores it.
fn record(a: f64) -> Result<dialog_query::Value> {
    Ok(dialog_query::Value::Composite(
        dialog_corpus::Composite::map([
            (
                dialog_query::Value::String("a".into()),
                dialog_query::Value::Float(a),
            ),
            (
                dialog_query::Value::String("b".into()),
                dialog_query::Value::String("t".into()),
            ),
        ])?,
    ))
}

/// A sum of a `float32` and `0.1`, and a quotient of a natural by `3`,
/// written into a `float32` member of a record or a `float32` entry of a
/// keyed collection, by a `deduce` and by an inductive rule, is kept as
/// its nearest `float32`, as a read through a wider claim of the same
/// relation sees: `0.6000000238418579` and `0.3333333432674408`, not the
/// 64-bit `0.6` and `1/3`.
#[dialog_common::test]
async fn it_keeps_a_variable_written_into_a_float32_member_as_its_nearest() -> Result<()> {
    let data = "(assert (x:1 :src/f32 0.5)) (assert (x:1 :src/n 1))";
    for (premises, nearest) in [
        (
            "(?p :src/f32 ?x) ({:of ?x :with 0.1} math/sum ?v)",
            "0.6000000238418579",
        ),
        (
            "(?p :src/n ?x) ({:of ?x :by 3} math/quotient ?v)",
            "0.3333333432674408",
        ),
    ] {
        for (head, read) in [
            ("(?p :x/rec {:a ?v :b \"t\"})", "(select (?p :wide/rec ?r))"),
            (
                "(?p :x/keyed {\"k\" ?v})",
                "(select (?p :wide/keyed {\"k\" ?r}))",
            ),
        ] {
            for rule in [
                format!("(deduce {head} {premises})"),
                format!("(induce {{:when #{{{premises}}} :assert #{{{head}}}}})"),
            ] {
                let mut notebook = notebook(&[&rule, data]).await?;
                let (rows, _) = notebook.submit(read).await?;
                assert!(
                    matches!(rows.as_slice(), [row] if row.contains(nearest)),
                    "{rule}: {rows:?}"
                );
            }
        }
    }
    Ok(())
}

/// A value read from a `float` field is no `float32` member or entry
/// (the maintainer, 2026-12-14: "wider type can't flow int narrower
/// one"): written into one by a `deduce` or an inductive rule, or sent
/// as a `float32` command's field by a handler, it is `Error::Mistyped`
/// naming the variable, the member's type and the read's, and nothing is
/// written.
#[dialog_common::test]
async fn it_refuses_a_float_read_written_into_a_float32_member() -> Result<()> {
    for document in [
        "(deduce (?p :x/rec {:a ?x :b \"t\"}) (?p :src/f ?x))",
        "(induce {:when   #{(?p :src/f ?x)}
                  :assert #{(?p :x/rec {:a ?x :b \"t\"})}})",
        "(deduce (?p :x/keyed {\"k\" ?x}) (?p :src/f ?x))",
        "(induce {:when   #{(?p :src/f ?x)}
                  :assert #{(?p :x/keyed {\"k\" ?x})}})",
        "(view/html (?p :app/page [:button {:onclick (:app/r! {:r ?x :t \"x\"})} \"go\"]) \
         (?p :src/f ?x))",
    ] {
        let refused = refusals(document);
        assert!(
            matches!(refused.as_slice(), [dialog_notation::Error::Mistyped(mistyped)]
                if mistyped.variable == "?x" && mistyped.declared == "float32"
                    && mistyped.bound == "float"),
            "{document}: {refused:?}"
        );
        let mut notebook = notebook(&["(assert (x:1 :src/f 0.1))"]).await?;
        let submitted = notebook.submit(document).await;
        assert!(
            matches!(
                submitted
                    .as_ref()
                    .map_err(|error| error.downcast_ref::<dialog_notation::Error>()),
                Err(Some(dialog_notation::Error::Mistyped(_)))
            ),
            "{document}: {submitted:?}"
        );
        for read in [
            "(select (?p :wide/rec ?r))",
            "(select (?p :wide/keyed {\"k\" ?r}))",
            "(select (?p :app/page ?h))",
        ] {
            let (rows, _) = notebook.submit(read).await?;
            assert!(rows.is_empty(), "{document} then {read}: {rows:?}");
        }
    }
    Ok(())
}

/// A handler sending a record whose `float32` member is a variable posts
/// the command as a write of it, which keeps the member as its nearest
/// `float32`: the command a rule receives holds `0.6000000238418579` of
/// the sum `0.6`, and `0.3333333432674408` of the quotient `1 / 3`, as an
/// `any` field the rule copies the whole command into shows.
#[dialog_common::test]
async fn it_keeps_a_variable_a_handler_sends_into_a_float32_command_as_its_nearest() -> Result<()> {
    for (premises, nearest) in [
        (
            "(?p :src/f32 ?x) ({:of ?x :with 0.1} math/sum ?v)",
            "0.6000000238418579",
        ),
        (
            "(?p :src/n ?x) ({:of ?x :by 3} math/quotient ?v)",
            "0.3333333432674408",
        ),
    ] {
        let mut notebook = notebook(&[
            &format!(
                "(view/html (?p :app/page [:button {{:onclick (:app/r! {{:r ?v :t \"x\"}})}} \"go\"]) \
                 {premises})"
            ),
            "(induce {:when   #{(?i :app/r! ?c)}
                      :assert #{(?i :seen/c ?c)}})",
            "(assert (x:1 :src/f32 0.5)) (assert (x:1 :src/n 1))",
        ])
        .await?;
        let mut page = notebook
            .page(
                "(select (x:1 :app/page {:html ?h}))",
                dialog_html::StringHost::default(),
            )
            .await?;
        notebook.frame(&mut page).await?;
        let command = page.html.fired(&dialog_html::Fired {
            binding: 0,
            data: Vec::new(),
        })?;
        let sent = command.text()?;
        let (_, said) = notebook.submit(&sent).await?;
        assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");
        let (rows, _) = notebook.submit("(select (?i :seen/c ?c))").await?;
        assert!(
            matches!(rows.as_slice(), [row] if row.contains(&format!(":r {nearest} "))),
            "{premises}: sent {sent}, kept {rows:?}"
        );
    }
    Ok(())
}

/// A peer's records and entries of `0.1`, unrounded (`x:1`) and as the
/// `float32` `0.1` (`x:2`), and of `0.2` (`x:3`): a read of the number
/// `0.1` written in the record's `float32` member or the entry finds
/// `x:1` and `x:2`, in a select, a rule's body, a view, and under
/// `unless` in a select and a view, which keep `x:3` alone.
#[dialog_common::test]
async fn it_reads_a_peers_unrounded_member_as_its_nearest_float32() -> Result<()> {
    let both = vec!["x:1", "x:2"];
    let other = vec!["x:3"];
    for pattern in ["(?p :x/rec {:a 0.1})", "(?p :x/keyed {\"k\" 0.1})"] {
        let mut book = notebook(&[
            "(assert (x:1 :app/title \"a\")) (assert (x:2 :app/title \"b\")) \
             (assert (x:3 :app/title \"c\"))",
            &format!("(deduce (?p :hit/a 1) {pattern})"),
            &format!("(view/html (?p :app/page [:b \"kept\"]) {pattern})"),
        ])
        .await?;
        for (subject, value) in [("x:1", 0.1), ("x:2", f64::from(0.1_f32)), ("x:3", 0.2)] {
            planted(&book, "xyz.x/rec", subject, record(value)?).await?;
            planted(
                &book,
                "xyz.x.keyed/k",
                subject,
                dialog_query::Value::Float(value),
            )
            .await?;
        }
        let mut wrong = Vec::new();
        for (read, answer) in [
            (format!("(select {pattern})"), &both),
            ("(select (?p :hit/a ?n))".to_string(), &both),
            ("(select (?p :app/page ?h))".to_string(), &both),
            (
                format!("(select (?p :app/title ?t) (unless {pattern}))"),
                &other,
            ),
        ] {
            let (rows, _) = book.submit(&read).await?;
            if &subjects(&rows) != answer {
                wrong.push(format!("{read}: {rows:?}, expected {answer:?}"));
            }
        }
        let mut unless = notebook(&[
            "(assert (x:1 :app/title \"a\")) (assert (x:2 :app/title \"b\")) \
             (assert (x:3 :app/title \"c\"))",
            &format!(
                "(view/html (?p :app/page [:b \"kept\"]) (?p :app/title ?t) (unless {pattern}))"
            ),
        ])
        .await?;
        for (subject, value) in [("x:1", 0.1), ("x:2", f64::from(0.1_f32)), ("x:3", 0.2)] {
            planted(&unless, "xyz.x/rec", subject, record(value)?).await?;
            planted(
                &unless,
                "xyz.x.keyed/k",
                subject,
                dialog_query::Value::Float(value),
            )
            .await?;
        }
        let (rows, _) = unless.submit("(select (?p :app/page ?h))").await?;
        if subjects(&rows) != other {
            wrong.push(format!(
                "view unless {pattern}: {rows:?}, expected {other:?}"
            ));
        }
        assert!(wrong.is_empty(), "{pattern}:\n{}", wrong.join("\n"));
    }
    Ok(())
}
