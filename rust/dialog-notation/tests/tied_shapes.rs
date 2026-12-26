//! A value within a map or a tuple is read as the value alone is (#1753):
//! each program here is asked of a value, of a record that holds it and of a
//! tuple that holds it, and the three answer alike.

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
                    "(claim (:c/a any) :xyz.c/a) (claim (:c/b any) :xyz.c/b)
                     (claim (:c/m* any) :xyz.c/m) (claim (:c/label* text) :xyz.c/label)
                     (concept (?x :k/p ?v) (?x :c/a ?v)) (concept (?x :k/p ?v) (?x :c/b ?v))
                     (concept (?x :k/q ?v) (?x :k/p ?v))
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
                                "(claim (:o/r{at}* any) :xyz.o/r{at}) (deduce (?x :o/r{at}* true) {body})"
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
