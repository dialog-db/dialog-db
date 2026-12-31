//! A value within a map or a tuple is read as the value alone is (#1753):
//! each program here is asked of a value, of a record that holds it and of a
//! tuple that holds it, and the three answer alike, under `unless` too. A
//! program that writes the value out is the exception: a value written out
//! alone is compared with the newest value of whatever type, and a map or a
//! tuple that holds it elects among the values of its shape, so there the
//! record and the tuple answer alike and the value alone is not compared.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// The premises of each program, where `<v>` is `v`, or what holds it. One
/// with `unless` is asked in a rule alone: a select that names a map outside
/// of it is refused.
const PROGRAMS: &[&[&str]] = &[
    &["(?x R <\"done\">)"],
    &["(?x R ?r)", "(?r = <\"done\">)"],
    &["(?x R ?r)", "(?r = ?s)", "(?s = <\"done\">)"],
    &["(?x R <?v>)", "(?v = \"done\")"],
    &["(?x R ?r)", "(?r = <?v>)", "(?v = \"done\")"],
    &["(?x R <(text ?v)>)"],
    &["(?x R <?v>)", "(_ :c/label* ?v)"],
    &["(?x R ?r)", "(?r = <?v>)", "(_ :c/label* ?v)"],
    &["(?x :c/a _)", "(?r = <\"done\">)", "(unless (?x R ?r))"],
    &[
        "(?x :c/a _)",
        "(?v = \"done\")",
        "(?r = <?v>)",
        "(unless (?x R ?r))",
    ],
];

/// A relation that two definitions conclude, one read through another
/// definition, and one of many values.
const RELATIONS: &[&str] = &[":k/p", ":k/q", ":c/m*"];

fn holding(text: &str, [open, close]: [&str; 2]) -> String {
    text.replace('<', open).replace('>', close)
}

#[dialog_common::test]
async fn it_reads_a_value_within_another_as_it_reads_the_value() -> Result<()> {
    let mut wrong = Vec::new();
    for newer in [":done", "4", "true", "\"b\"", "\"done\""] {
        let mut answers: Vec<Vec<(String, String)>> = Vec::new();
        for held in [["", ""], ["{:m ", "}"], ["[", "]"]] {
            let mut notebook = Notebook::open().await?;
            notebook
                .submit(
                    "(concept :c/a :the xyz.c/a :as any) (concept :c/b :the xyz.c/b :as any)
                     (concept :c/m :the xyz.c/m :as any) (concept :c/label :the xyz.c/label :as text)
                     (concept :k/p :the app.k/p :as any) (concept :k/q :the app.k/q :as any)
                     (rule (deduce (?x :k/p ?v)) (?x :c/a ?v)) (rule (deduce (?x :k/p ?v)) (?x :c/b ?v))
                     (rule (deduce (?x :k/q ?v)) (?x :k/p ?v))
                     (assert (l:1 :c/label* \"done\"))",
                )
                .await?;
            for (first, second) in [(":c/a", ":c/b"), (":c/m*", ":c/m*")] {
                for (the, value) in [(first, "\"done\""), (second, newer)] {
                    let value = holding(&format!("<{value}>"), held);
                    notebook
                        .submit(&format!("(assert (c:1 {the} {value}))"))
                        .await?;
                }
            }
            let mut said = Vec::new();
            for relation in RELATIONS {
                for program in PROGRAMS {
                    let premises: Vec<_> = program
                        .iter()
                        .map(|premise| {
                            holding(premise, held).replace(" R ", &format!(" {relation} "))
                        })
                        .collect();
                    // A select begins with a read, so the read stays first.
                    let mut turned = premises.clone();
                    turned[1..].reverse();
                    let mut last: Vec<_> = premises.clone();
                    last.reverse();
                    for (body, selects) in [
                        (premises.join(" "), true),
                        (turned.join(" "), true),
                        (last.join(" "), false),
                    ] {
                        let at = said.len();
                        let _ = notebook
                            .submit(&format!(
                                "(concept :o/r{at} :the xyz.o/r{at} :as any) (rule (deduce (?x :o/r{at}* true)) {body})"
                            ))
                            .await;
                        for (form, read) in [
                            ("select", format!("(select {body})")),
                            ("rule", format!("(select (?x :o/r{at}* ?v))")),
                        ] {
                            if form == "select" && (!selects || body.contains("unless")) {
                                continue;
                            }
                            let found = match notebook.submit(&read).await {
                                Ok(answer) if answer.0.is_empty() => "nothing".to_string(),
                                Ok(_) => "found".to_string(),
                                Err(error) => format!("refused, {error:#}"),
                            };
                            said.push((format!("{newer} newer, {form}: {body}"), found));
                        }
                    }
                }
            }
            answers.push(said);
        }
        let [plain, records, tuples] = &answers[..] else {
            unreachable!("three")
        };
        for (at, (_, rows)) in plain.iter().enumerate() {
            let body = |program: &str| program.split_once(": ").map(|(_, body)| body.to_string());
            let written = body(&records[at].0).is_some_and(|body| body.contains("\"done\""));
            if written {
                if records[at].1 != tuples[at].1 {
                    let (program, found) = &records[at];
                    wrong.push(format!(
                        "{program}: {found}, and {} of a tuple",
                        tuples[at].1
                    ));
                }
                continue;
            }
            for (program, found) in [&records[at], &tuples[at]] {
                if rows != found {
                    wrong.push(format!("{program}: {found}, and {rows} of the value"));
                }
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    Ok(())
}

/// A type written on a member says what a read elects among, and not what a
/// rule may write or tie: `[(natural ?a)]` built of a `4.3` holds the `4.3`,
/// in every form and whether the tie has a name or none.
#[dialog_common::test]
async fn it_builds_a_value_of_a_member_its_type_reads_as_another() -> Result<()> {
    let mut wrong = Vec::new();
    for (stored, kind) in [
        ("4.3", "natural"),
        ("9007199254740993", "float"),
        ("4", "natural"),
    ] {
        let mut notebook = Notebook::open().await?;
        let member = format!("({kind} ?a)");
        notebook
            .submit(&format!(
                "(concept :a/n :the xyz.a/n :as any) (concept :a/m :the xyz.a/m :as any) (concept :o/r :the xyz.o/r :as any)
                 (concept :o/e :the xyz.o/e :as any) (concept :o/i :the xyz.o/i :as any)
                 (concept :o/t :the xyz.o/t :as any) (concept :k/c :the app.k/c :as {{:k any}})
                 (rule (deduce (?p :o/r [{member}])) (?p :a/n ?a))
                 (rule (deduce (?p :k/c {{:k {member}}})) (?p :a/n ?a))
                 (rule (?p :a/m! _) @name :t/e (?p :a/n ?a) (assert (?p :o/e [0 {member}])))
                 (induce {{:when #{{(?p :a/m _) (?p :a/n ?a) (unless (?p :o/i _))}}
                           :assert #{{(?p :o/i [{member}])}}}})
                 (rule (deduce (?p :o/t* 1)) (?p :a/n ?a) (?r = [{member}]))
                 (rule (deduce (?p :o/t* 2)) (?p :a/n ?a) (_ = [{member}]))
                 (assert (t:1 :a/n {stored}))
                 (assert (t:1 :a/m 1)) (assert (t:1 :a/m! 1))"
            ))
            .await?;
        for (read, holds) in [
            ("(?p :o/r ?v)", format!("[{stored}]")),
            ("(?p :k/c ?v)", format!("{{:k {stored}}}")),
            ("(?p :o/e ?v)", format!("[0 {stored}]")),
            ("(?p :o/i ?v)", format!("[{stored}]")),
            ("(?p :o/t* 1)", String::new()),
            ("(?p :o/t* 2)", String::new()),
            (&format!("(?p :a/n ?a) (?r = [{member}])"), String::new()),
            (&format!("(?p :a/n ?a) (_ = [{member}])"), String::new()),
        ] {
            match notebook.submit(&format!("(select {read})")).await {
                Ok((rows, ..)) if rows.len() == 1 && rows[0].contains(&holds) => {}
                Ok((rows, ..)) => wrong.push(format!("{member} of {stored}, {read}: {rows:?}")),
                Err(error) => wrong.push(format!("{member} of {stored}, {read}: {error:#}")),
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    Ok(())
}

/// Under `unless`, a map, a tuple and a plain variable alike are read as of
/// the types the premises outside give, so it calls absent only what the
/// positive read does not find (#1851).
#[dialog_common::test]
async fn it_reads_alike_under_unless_where_another_premise_types_the_value() -> Result<()> {
    for held in [["", ""], ["{:m ", "}"], ["[", "]"]] {
        let mut notebook = Notebook::open().await?;
        let program = holding(
            "(concept :c/a :the xyz.c/a :as any) (concept :c/b :the xyz.c/b :as any)
             (concept :c/label :the xyz.c/label :as text)
             (concept :k/p :the app.k/p :as any)
             (concept :o/r :the xyz.o/r :as any) (concept :o/n :the xyz.o/n :as any)
             (rule (deduce (?x :k/p ?v)) (?x :c/a ?v)) (rule (deduce (?x :k/p ?v)) (?x :c/b ?v))
             (rule (deduce (?x :o/r* true)) (_ :c/label* ?v) (?r = <?v>) (?x :k/p ?r))
             (rule (deduce (?x :o/n* true)) (?x :c/a _) (_ :c/label* ?v) (?r = <?v>)
                 (unless (?x :k/p ?r)))
             (assert (l:1 :c/label* \"done\"))",
            held,
        );
        notebook.submit(&program).await?;
        for write in [
            "(assert (c:1 :c/a <\"done\">))",
            "(assert (c:1 :c/b <:done>))",
        ] {
            notebook.submit(&holding(write, held)).await?;
        }
        for (read, holds) in [(":o/r*", true), (":o/n*", false)] {
            let rows = notebook
                .submit(&format!("(select (?x {read} ?v))"))
                .await?
                .0;
            assert_eq!(!rows.is_empty(), holds, "{held:?} {read}: {rows:?}");
        }
    }
    Ok(())
}
