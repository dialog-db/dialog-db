//! A member of a record and an entry of a keyed collection of a number type
//! are what a field of the type is, on each side: what a rule or a handler
//! writes into one, a wider number refused in a sized one, and a number
//! written out read there, in a select, a rule's body, `unless` and a
//! view.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;

#[path = "support/asking.rs"]
mod asking;
use asking::asking;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = r#"
(concept :src/f2 :the xyz.src/f2 :as float)
(concept :src/n :the xyz.src/n :as natural)
(concept :src/f :the xyz.src/f :as float)
(concept :x/rec :the xyz.x/rec :as {:a float :b text})
(concept :x/keyed :the xyz.x.keyed :as {text float})
(concept :wide/rec :the xyz.x/rec :as {:a float :b text})
(concept :wide/keyed :the xyz.x.keyed :as {text float})
(concept :hit/a :the xyz.hit/a :as natural)
(concept :x/small :the xyz.x/small :as {:a natural8 :b text})
(concept :x/smalls :the xyz.x.smalls :as {text natural8})
(concept :app/s :the xyz.app/s :as {:s natural8 :t text})
(concept :seen/c :the xyz.seen/c :as any)
(concept :app/title :the xyz.app/title :as text)
(concept :app/page :the xyz.app/page :as {:html any})
(concept :app/r :the xyz.app/r :as {:r float :t text})"#;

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
            row.trim_start_matches(['(', '['])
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

/// A sum of a `float` and `0.1`, and a quotient of a natural by `3`,
/// written into a `float` member of a record or a `float` entry of a keyed
/// collection, by a `deduce` and by an inductive rule, is kept, as a read
/// through another claim of the same relation sees.
#[dialog_common::test]
async fn it_keeps_a_variable_written_into_a_float_member() -> Result<()> {
    let data = "(assert (x:1 :src/f2 0.5)) (assert (x:1 :src/n 1))";
    for (premises, kept) in [
        ("(?p :src/f2 ?x) ({:of ?x :with 0.1} math-sum ?v)", "0.6"),
        (
            "(?p :src/n ?x) ({:of ?x :by 3} math-quotient ?v)",
            "0.3333333333333333",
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
                format!("(rule (deduce {head}) {premises})"),
                format!("(induce {{:when #{{{premises}}} :assert #{{{head}}}}})"),
            ] {
                let mut notebook = notebook(&[&rule, data]).await?;
                let (rows, _) = notebook.submit(read).await?;
                assert!(
                    matches!(rows.as_slice(), [row] if row.contains(kept)),
                    "{rule}: {rows:?}"
                );
            }
        }
    }
    Ok(())
}

/// A value read from a `natural` field is no `natural8` member or entry
/// (the maintainer, 2026-12-14: "wider type can't flow int narrower
/// one"): written into one by a `deduce` or an inductive rule, or sent
/// as a `natural8` command's field by a handler, it is `Error::Mistyped`
/// naming the variable, the member's type and the read's, and nothing is
/// written.
#[dialog_common::test]
async fn it_refuses_a_natural_read_written_into_a_sized_member() -> Result<()> {
    for document in [
        "(rule (deduce (?p :x/small {:a ?x :b \"t\"})) (?p :src/n ?x))",
        "(induce {:when   #{(?p :src/n ?x)}
                  :assert #{(?p :x/small {:a ?x :b \"t\"})}})",
        "(rule (deduce (?p :x/smalls {\"k\" ?x})) (?p :src/n ?x))",
        "(induce {:when   #{(?p :src/n ?x)}
                  :assert #{(?p :x/smalls {\"k\" ?x})}})",
        "(view/html (?p :app/page [:button {:onclick (:app/s! {:s ?x :t \"x\"})} \"go\"]) \
         (?p :src/n ?x))",
    ] {
        let refused = refusals(document);
        assert!(
            matches!(refused.as_slice(), [dialog_notation::Error::Mistyped(mistyped)]
                if mistyped.variable == "?x" && mistyped.declared == "natural8"
                    && mistyped.bound == "natural"),
            "{document}: {refused:?}"
        );
        let mut notebook = notebook(&["(assert (x:1 :src/n 1))"]).await?;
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
            "(select (?p :x/small ?r))",
            "(select (?p :x/smalls {\"k\" ?r}))",
            "(select (?p :app/page ?h))",
        ] {
            let (rows, _) = notebook.submit(read).await?;
            assert!(rows.is_empty(), "{document} then {read}: {rows:?}");
        }
    }
    Ok(())
}

/// A handler sending a record whose `float` member is a variable posts the
/// command as a write of it: the command a rule receives holds the sum
/// `0.6` and the quotient `1 / 3`, as an `any` field the rule copies the
/// whole command into shows.
#[dialog_common::test]
async fn it_keeps_a_variable_a_handler_sends_into_a_float_command() -> Result<()> {
    for (premises, kept) in [
        ("(?p :src/f2 ?x) ({:of ?x :with 0.1} math-sum ?v)", "0.6"),
        (
            "(?p :src/n ?x) ({:of ?x :by 3} math-quotient ?v)",
            "0.3333333333333333",
        ),
    ] {
        let mut notebook = notebook(&[
            &format!(
                "(view/html (?p :app/page [:button {{:onclick (:app/r! {{:r ?v :t \"x\"}})}} \"go\"]) \
                 {premises})"
            ),
            "(induce {:when   #{(?i :app/r! ?c)}
                      :assert #{(?i :seen/c ?c)}})",
            "(assert (x:1 :src/f2 0.5)) (assert (x:1 :src/n 1))",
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
            command: None,
        })?;
        let sent = command.text()?;
        let (_, said) = notebook.submit(&sent).await?;
        assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");
        let (rows, _) = notebook.submit("(select (?i :seen/c ?c))").await?;
        assert!(
            matches!(rows.as_slice(), [row] if row.contains(&format!(":r {kept} "))),
            "{premises}: sent {sent}, kept {rows:?}"
        );
    }
    Ok(())
}

/// A peer's records and entries of `0.1` (`x:1`), of the float next to it
/// (`x:2`), and of `0.2` (`x:3`): a read of the number `0.1` written in the
/// record's `float` member or the entry finds `x:1` alone, in a select, a
/// rule's body, a view, and under `unless` in a select and a view, which
/// keep the others.
#[dialog_common::test]
async fn it_reads_a_peers_member_by_the_number_it_holds() -> Result<()> {
    let held = vec!["x:1"];
    let other = vec!["x:2", "x:3"];
    for pattern in ["(?p :x/rec {:a 0.1})", "(?p :x/keyed {\"k\" 0.1})"] {
        let mut book = notebook(&[
            "(assert (x:1 :app/title \"a\")) (assert (x:2 :app/title \"b\")) \
             (assert (x:3 :app/title \"c\"))",
            &format!("(rule (deduce (?p :hit/a 1)) {pattern})"),
            &format!("(view/html (?p :app/page [:b \"kept\"]) {pattern})"),
        ])
        .await?;
        for (subject, value) in [("x:1", 0.1), ("x:2", 0.1_f64.next_up()), ("x:3", 0.2)] {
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
            (asking(&pattern), &held),
            ("(select (?p :hit/a ?n))".to_string(), &held),
            ("(select (?p :app/page ?h))".to_string(), &held),
            (
                format!("(select [?p ?t] (?p :app/title ?t) (unless {pattern}))"),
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
        for (subject, value) in [("x:1", 0.1), ("x:2", 0.1_f64.next_up()), ("x:3", 0.2)] {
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
