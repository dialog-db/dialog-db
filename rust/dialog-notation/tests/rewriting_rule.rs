//! A rule that rewrites the one value it reads, `"yes"` where it said
//! `"open"`, is kept and its value stands: saved alone, beside rules that do
//! close a cycle, and on a peer that pulled it (`notes/attribute-heads.md`,
//! "The one decision kept is a rewrite").

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Result, ensure};
use dialog_notation::Query;
use dialog_query::ConceptConclusion;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = "(concept :n/e :the xyz.n/e :as text) (concept :n/r :the xyz.n/r :as integer)
    (concept :n/up :the xyz.n/up :as entity) (concept :n/s :the xyz.n.s :as {text text})
    (concept :c/n :the xyz.c/n :as any) (concept :s/p :the xyz.s/p :as any)
    (concept :s/q :the xyz.s/q :as any) (concept :n/i :the xyz.n/e :as integer)
    (concept :n/any :the xyz.n/e :as any) (concept :n/m :the xyz.n/m :as text)
    (concept :s/a :the xyz.n.s/a :as text)
    (concept :rule/quarantined :the dialog.rule/quarantined :as entity)";

const FACTS: &str = r#"(assert (a:1 :n/e "open")) (assert (a:2 :n/e "shut"))
    (assert (a:3 :n/up a:1)) (assert (a:1 :n/r 12)) (assert (a:2 :n/r 3))
    (assert (a:1 :n/s {"a" "open"})) (assert (a:1 :n/s {"b" "open"})) (assert (a:1 :c/n 7))"#;

/// Two that close a cycle through an `unless`, of which one is set aside.
const CYCLE: [&str; 2] = [
    "(rule (deduce (?x :s/p ?v)) (?x :c/n ?v) (unless (?x :s/q ?v)))",
    "(rule (deduce (?x :s/q ?v)) (?x :s/p ?v))",
];

const OPENED: &str = r#"(rule (deduce (?p :n/e "yes")) (?p :n/e "open"))"#;

/// How many rules are set aside, and the rows of `pattern`.
async fn said(notebook: &mut Notebook, pattern: &str) -> Result<(usize, Vec<String>)> {
    let (aside, _) = notebook
        .submit("(select (?r :rule/quarantined* ?c))")
        .await?;
    let (mut rows, _) = notebook.submit(&format!("(select {pattern})")).await?;
    rows.sort();
    Ok((aside.len(), rows))
}

/// What a notebook that holds `rules` says of `pattern`, one that a peer
/// pulled from it says too, whether the facts or the rules came first.
async fn saved(rules: &[&str], pattern: &str) -> Result<(usize, Vec<String>)> {
    let mut answers = Vec::new();
    for facts_first in [true, false] {
        let (mut one, mut other) = Notebook::open_two().await?;
        one.submit(CLAIMS).await?;
        if facts_first {
            one.submit(FACTS).await?;
        }
        for rule in rules {
            one.submit(rule).await?;
        }
        if !facts_first {
            one.submit(FACTS).await?;
        }
        answers.push(said(&mut one, pattern).await?);
        let upstream = other.branch.set_upstream(&one.branch);
        upstream.perform(&other.operator).await?;
        let pull = other
            .branch
            .pull(dialog_repository::Download::MinimalRanges);
        pull.perform(&other.operator).await?;
        other.submit(CLAIMS).await?;
        other
            .submit("(concept :s/a :the xyz.n.s/a :as text)")
            .await?;
        answers.push(said(&mut other, pattern).await?);
    }
    let first = answers.swap_remove(0);
    ensure!(
        answers.iter().all(|answer| *answer == first),
        "{rules:?}: {first:?}, then {answers:?}"
    );
    Ok(first)
}

#[dialog_common::test]
async fn it_keeps_a_rule_that_rewrites_the_value_it_reads() -> Result<()> {
    let kept: [(&[&str], &str, &[&str]); 8] = [
        // By a constant, by a comparison, and one after the other.
        (
            &[OPENED],
            "(?p :n/e ?v)",
            &[r#"(a:1 :n/e "yes")"#, r#"(a:2 :n/e "shut")"#],
        ),
        (
            &["(rule (deduce (?p :n/r 10)) (?p :n/r ?n) (?n > 10))"],
            "(?p :n/r ?v)",
            &["(a:1 :n/r 10)", "(a:2 :n/r 3)"],
        ),
        (
            &[
                OPENED,
                r#"(rule (deduce (?p :n/e "done")) (?p :n/e "yes"))"#,
            ],
            "(?p :n/e ?v)",
            &[r#"(a:1 :n/e "done")"#, r#"(a:2 :n/e "shut")"#],
        ),
        // A read of the value it replaced finds nothing.
        (&[OPENED], r#"(?p :n/e "open")"#, &[]),
        // Of one entity, named.
        (
            &[r#"(rule (deduce (a:1 :n/e "yes")) (a:1 :n/e "open"))"#],
            "(?p :n/e ?v)",
            &[r#"(a:1 :n/e "yes")"#, r#"(a:2 :n/e "shut")"#],
        ),
        // Of one entry of a collection, and of each.
        (
            &[r#"(rule (deduce (?p :n/s {"a" "yes"})) (?p :n/s {"a" "open"}))"#],
            "(?p :n/s {?k ?v})",
            &[r#"(a:1 :n/s {"a" "yes"})"#, r#"(a:1 :n/s {"b" "open"})"#],
        ),
        (
            &[r#"(rule (deduce (?p :n/s {?k "yes"})) (?p :n/s {?k "open"}))"#],
            "(?p :n/s {?k ?v})",
            &[r#"(a:1 :n/s {"a" "yes"})"#, r#"(a:1 :n/s {"b" "yes"})"#],
        ),
        // Beside one that passes the value on, which passes on what stands.
        (
            &[
                OPENED,
                "(rule (deduce (?p :n/e ?v)) (?p :n/up ?q) (?q :n/e ?v))",
            ],
            "(?p :n/e ?v)",
            &[
                r#"(a:1 :n/e "yes")"#,
                r#"(a:2 :n/e "shut")"#,
                r#"(a:3 :n/e "yes")"#,
            ],
        ),
    ];
    for (rules, pattern, rows) in kept {
        assert_eq!(
            saved(rules, pattern).await?,
            (0, rows.iter().map(|row| row.to_string()).collect()),
            "{rules:?}"
        );
    }
    Ok(())
}

/// Two rules that rewrite each other's value are kept, and a cell whose value
/// goes round holds one of the two. A cell neither reads is as it was.
#[dialog_common::test]
async fn it_keeps_two_rules_that_rewrite_each_other() -> Result<()> {
    let back = r#"(rule (deduce (?p :n/e "open")) (?p :n/e "yes"))"#;
    for rules in [[OPENED, back], [back, OPENED]] {
        let (aside, rows) = saved(&rules, "(a:1 :n/e ?v)").await?;
        assert_eq!((aside, rows.len()), (0, 1), "{rules:?}: {rows:?}");
        let either = [r#"(a:1 :n/e "yes")"#, r#"(a:1 :n/e "open")"#];
        assert!(either.contains(&rows[0].as_str()), "{rows:?}");
        let (_, rows) = saved(&rules, "(a:2 :n/e ?v)").await?;
        assert_eq!(rows, [r#"(a:2 :n/e "shut")"#], "{rules:?}");
    }
    Ok(())
}

/// One rule of the cycle is set aside, and not the rewrite.
#[dialog_common::test]
async fn it_keeps_a_rewrite_beside_rules_that_close_a_cycle() -> Result<()> {
    let yes = r#"(a:1 :n/e "yes")"#;
    for rules in [[OPENED, CYCLE[0], CYCLE[1]], [CYCLE[0], CYCLE[1], OPENED]] {
        let (aside, rows) = saved(&rules, "(a:1 :n/e ?v)").await?;
        assert_eq!((aside, rows), (1, vec![yes.to_string()]), "{rules:?}");
    }
    Ok(())
}

/// What reads another cell of the relation, or makes a value of the one it
/// read, is no such rewrite, and is set aside as it was.
#[dialog_common::test]
async fn it_sets_aside_a_rule_that_decides_on_another_cell() -> Result<()> {
    let aside: [&[&str]; 6] = [
        &[r#"(rule (deduce (?p :n/e "yes")) (?p :n/up ?q) (?q :n/e "open"))"#],
        &[r#"(rule (deduce (a:1 :n/e "yes")) (a:2 :n/e "shut"))"#],
        &["(rule (deduce (?p :n/r ?m)) (?p :n/r ?n) ({:of ?n :with 1} math-sum ?m))"],
        &[r#"(rule (deduce (?p :n/s {"k" "yes"})) (?p :n/s {_ "open"}))"#],
        &[r#"(rule (deduce (?p :n/s {?k "yes"})) (?p :n/s {?k _}) (?p :n/s {?j "open"}))"#],
        &[
            r#"(rule (deduce (?p :n/s {"a" "no"})) (?p :n/s {"b" "open"}))"#,
            r#"(rule (deduce (?p :n/s {"b" "no"})) (?p :n/s {"a" "open"}))"#,
        ],
    ];
    for rules in aside {
        let (count, _) = saved(rules, "(?p :n/e ?v)").await?;
        assert_eq!(count, 1, "{rules:?}");
    }
    Ok(())
}

/// A value written after the one a rule rewrites succeeds it, and is
/// rewritten in its turn where the rule reads it.
#[dialog_common::test]
async fn it_gives_way_to_a_later_write() -> Result<()> {
    for rule in [
        OPENED,
        r#"(rule (deduce (a:1 :n/e "yes")) (a:1 :n/e "open"))"#,
    ] {
        let mut notebook = Notebook::open().await?;
        for text in [CLAIMS, FACTS, rule] {
            notebook.submit(text).await?;
        }
        for (written, read) in [("shut", "shut"), ("open", "yes"), ("shut", "shut")] {
            let write = format!(r#"(assert (a:1 :n/e "{written}"))"#);
            notebook.submit(&write).await?;
            let (aside, rows) = said(&mut notebook, "(a:1 :n/e ?v)").await?;
            assert_eq!(aside, 0, "{rule}");
            assert_eq!(rows, [format!(r#"(a:1 :n/e "{read}")"#)], "{rule}");
        }
    }
    Ok(())
}

/// A premise that names all it reads counts for how new the value is, as one
/// that binds a variable does: in a cycle and out of one.
#[dialog_common::test]
async fn it_stands_as_new_as_a_premise_of_constants() -> Result<()> {
    for passing in [
        "",
        "(rule (deduce (?p :n/e ?v)) (?p :n/up ?q) (?q :n/e ?v))",
    ] {
        for premise in ["(a:1 :n/r 13)", "(_ :n/r 13)"] {
            let mut notebook = Notebook::open().await?;
            let rule = format!(r#"(rule (deduce (a:2 :n/e "late")) {premise})"#);
            for text in [CLAIMS, FACTS, passing, &rule, "(assert (a:1 :n/r 13))"] {
                notebook.submit(text).await?;
            }
            let (aside, rows) = said(&mut notebook, "(a:2 :n/e ?v)").await?;
            assert_eq!(aside, 0, "{passing} {rule}");
            assert_eq!(rows, [r#"(a:2 :n/e "late")"#], "{passing} {rule}");
        }
    }
    Ok(())
}

/// Every row `rows` of `query` says, in order.
fn told(query: &Query, rows: &[ConceptConclusion]) -> Result<Vec<String>> {
    let mut said = rows
        .iter()
        .map(|row| Ok(query.row(row)?.to_string()))
        .collect::<Result<Vec<_>>>()?;
    said.sort();
    Ok(said)
}

/// `into` takes what `from`, a branch beside it, holds.
async fn pull(into: &Notebook, from: &Notebook) -> Result<()> {
    let upstream = into.branch.set_upstream(&from.branch);
    upstream.perform(&into.operator).await?;
    let pull = into.branch.pull(dialog_repository::Download::MinimalRanges);
    pull.perform(&into.operator).await?;
    Ok(())
}

/// A subscription over a rewrite follows each write of the cell, and says
/// what one begun afterwards says.
#[dialog_common::test]
async fn it_follows_the_cell_in_a_subscription() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    notebook.submit(OPENED).await?;
    let query = notebook.select("(select (?p :n/e ?v))")?;
    let mut live = notebook.branch.subscribe(query.select.clone());
    live.poll(&notebook.operator).await?;
    let written = [
        ("open", "yes"),
        ("shut", "shut"),
        ("open", "yes"),
        ("yes", "yes"),
        ("shut", "shut"),
    ];
    for (value, answer) in written {
        let write = format!(r#"(assert (a:1 :n/e "{value}"))"#);
        notebook.submit(&write).await?;
        live.poll(&notebook.operator).await?;
        let rows = told(&query, live.results())?;
        assert_eq!(rows, [format!("(a:1 :n/e {answer:?})")], "{value}");
        let mut anew = notebook.branch.subscribe(query.select.clone());
        anew.poll(&notebook.operator).await?;
        assert_eq!(rows, told(&query, anew.results())?, "{value}");
    }
    Ok(())
}

/// Two replicas write the cell apart and take each other's write, either one
/// first: both answer by the one value that won, rewritten, also where two
/// rules rewrite each other's value.
#[dialog_common::test]
async fn it_answers_alike_on_two_replicas_that_wrote_the_cell_apart() -> Result<()> {
    let back = r#"(rule (deduce (?p :n/e "open")) (?p :n/e "yes"))"#;
    for rules in [&[OPENED][..], &[OPENED, back]] {
        for (mine, theirs) in [("open", "shut"), ("shut", "open"), ("open", "yes")] {
            for first in [true, false] {
                let (mut one, mut other) = Notebook::open_two().await?;
                one.submit(CLAIMS).await?;
                for rule in rules {
                    one.submit(rule).await?;
                }
                pull(&other, &one).await?;
                other.submit(CLAIMS).await?;
                one.submit(&format!(r#"(assert (a:1 :n/e "{mine}"))"#))
                    .await?;
                other
                    .submit(&format!(r#"(assert (a:1 :n/e "{theirs}"))"#))
                    .await?;
                match first {
                    true => {
                        pull(&other, &one).await?;
                        pull(&one, &other).await?;
                    }
                    false => {
                        pull(&one, &other).await?;
                        pull(&other, &one).await?;
                    }
                }
                let (aside, rows) = said(&mut one, "(a:1 :n/e ?v)").await?;
                let case = format!("{rules:?} {mine} {theirs} {first}: {rows:?}");
                assert_eq!((aside, rows.len()), (0, 1), "{case}");
                let answer = said(&mut other, "(a:1 :n/e ?v)").await?;
                assert_eq!(answer, (0, rows.clone()), "{case}");
                if rules.len() == 1 {
                    assert_ne!(rows, [r#"(a:1 :n/e "open")"#], "{case}");
                }
            }
        }
    }
    Ok(())
}

/// One relation claimed under two types: a rule reads the cell through one and
/// writes it through the other. Each read finds the last value its own type
/// holds, whichever a read of the cycle starts from.
#[dialog_common::test]
async fn it_reads_through_each_type_what_a_rewrite_makes_of_another() -> Result<()> {
    let relayed = "(rule (deduce (?p :n/m* ?v)) (?p :n/e ?v))";
    let text = r#"(rule (deduce (?p :n/e "b")) (?p :n/i 1))"#;
    let number = r#"(rule (deduce (?p :n/i 7)) (?p :n/e "open"))"#;
    let cases: [(&str, &str, &str, &[&str]); 9] = [
        (
            "(assert (a:9 :n/i 1))",
            text,
            "(a:9 :n/e ?v)",
            &[r#"(a:9 :n/e "b")"#],
        ),
        (
            "(assert (a:9 :n/i 1))",
            text,
            "(a:9 :n/i ?v)",
            &["(a:9 :n/i 1)"],
        ),
        (
            "(assert (a:9 :n/i 1))",
            text,
            "(a:9 :n/any ?v)",
            &[r#"(a:9 :n/any "b")"#],
        ),
        (
            "(assert (a:9 :n/i 1))",
            text,
            "(a:9 :n/m* ?v)",
            &[r#"(a:9 :n/m* "b")"#],
        ),
        (
            "(assert (a:9 :n/i 1))",
            text,
            r#"(?p :n/e "b")"#,
            &[r#"(a:9 :n/e "b")"#],
        ),
        (
            r#"(assert (a:9 :n/e "open"))"#,
            number,
            "(a:9 :n/i ?v)",
            &["(a:9 :n/i 7)"],
        ),
        (
            r#"(assert (a:9 :n/e "open"))"#,
            number,
            "(a:9 :n/e ?v)",
            &[r#"(a:9 :n/e "open")"#],
        ),
        (
            r#"(assert (a:9 :n/e "open"))"#,
            number,
            "(a:9 :n/any ?v)",
            &["(a:9 :n/any 7)"],
        ),
        (
            r#"(assert (a:9 :n/e "shut"))"#,
            number,
            "(a:9 :n/i ?v)",
            &[],
        ),
    ];
    for (fact, rule, pattern, rows) in cases {
        let (aside, found) = saved(&[fact, rule, relayed], pattern).await?;
        ensure!(
            aside == 0 && found == rows,
            "{rule}, {pattern}: {found:?}, {aside} set aside"
        );
    }
    Ok(())
}

/// A cycle reads its relation by each name as a select does: `:n/i` the last
/// integer beside a later text, `:n/e*` a text that is no longer the last.
#[dialog_common::test]
async fn it_reads_an_older_value_by_the_name_that_answers_it() -> Result<()> {
    let written = [
        r#"(assert (a:9 :n/i* 1))"#,
        r#"(assert (a:9 :n/e* "old"))"#,
        r#"(assert (a:9 :n/e* "late"))"#,
    ];
    let late = r#"(a:9 :n/e* "late")"#;
    let old = r#"(a:9 :n/e* "old")"#;
    let made = r#"(a:9 :n/e* "made")"#;
    let cases: [(&[&str], &str, &[&str]); 3] = [
        (
            &[r#"(rule (deduce (?p :n/e* "made")) (?p :n/i 1))"#],
            "(a:9 :n/e* ?v)",
            &[late, made, old],
        ),
        (
            &[
                r#"(rule (deduce (?p :n/i 7)) (?p :n/e* "old"))"#,
                r#"(rule (deduce (?p :n/i 8)) (?p :n/e "none"))"#,
            ],
            "(a:9 :n/i* ?v)",
            &["(a:9 :n/i* 1)", "(a:9 :n/i* 7)"],
        ),
        // A rule of the last value does not read the older one.
        (
            &[
                r#"(rule (deduce (?p :n/i 7)) (?p :n/e "old"))"#,
                r#"(rule (deduce (?p :n/i 8)) (?p :n/e* "none"))"#,
            ],
            "(a:9 :n/i* ?v)",
            &["(a:9 :n/i* 1)"],
        ),
    ];
    for (rules, pattern, rows) in cases {
        let texts: Vec<&str> = written.iter().chain(rules).copied().collect();
        let (aside, found) = saved(&texts, pattern).await?;
        ensure!(
            aside == 0 && found == rows,
            "{rules:?}, {pattern}: {found:?}, {aside} set aside"
        );
    }
    Ok(())
}

/// An entry of a collection is a relation too. A rule that rewrites it is
/// kept, and its value stands, by whichever name it reads and writes it, and
/// whichever a select asks for: the last value by both, and each it had by the
/// relation's `*`.
#[dialog_common::test]
async fn it_rewrites_an_entry_by_either_of_its_names() -> Result<()> {
    let yes: &[&str] = &["open", "yes"];
    let cases: [(&[&str], &[&str], &str); 8] = [
        (
            &[r#"(rule (deduce (?p :n/s {"a" "yes"})) (?p :n/s {"a" "open"}))"#],
            yes,
            "open",
        ),
        (
            &[r#"(rule (deduce (?p :n/s {?k "yes"})) (?p :n/s {?k "open"}))"#],
            yes,
            "yes",
        ),
        (
            &[r#"(rule (deduce (?p :s/a "yes")) (?p :s/a "open"))"#],
            yes,
            "open",
        ),
        (
            &[r#"(rule (deduce (?p :s/a "yes")) (?p :n/s {"a" "open"}))"#],
            yes,
            "open",
        ),
        (
            &[r#"(rule (deduce (?p :n/s {"a" "yes"})) (?p :s/a "open"))"#],
            yes,
            "open",
        ),
        (
            &[r#"(rule (deduce (a:1 :n/s {"a" "yes"})) (a:1 :n/s {"a" "open"}))"#],
            yes,
            "open",
        ),
        // One after the other, and by one name after the other.
        (
            &[
                r#"(rule (deduce (?p :n/s {"a" "yes"})) (?p :n/s {"a" "open"}))"#,
                r#"(rule (deduce (?p :n/s {"a" "done"})) (?p :n/s {"a" "yes"}))"#,
            ],
            &["done", "open", "yes"],
            "open",
        ),
        (
            &[
                r#"(rule (deduce (?p :s/a "yes")) (?p :n/s {"a" "open"}))"#,
                r#"(rule (deduce (?p :n/s {"a" "done"})) (?p :s/a "yes"))"#,
            ],
            &["done", "open", "yes"],
            "open",
        ),
    ];
    for (rules, held, b) in cases {
        let a = if held.len() == 3 { "done" } else { "yes" };
        let entry = |key: &str, value: &str| format!("(a:1 :n/s {{{key:?} {value:?}}})");
        let every = held.iter().map(|v| format!("(a:1 :s/a* {v:?})")).collect();
        for (pattern, rows) in [
            ("(?p :n/s {?k ?v})", vec![entry("a", a), entry("b", b)]),
            (r#"(?p :n/s {"a" ?v})"#, vec![entry("a", a)]),
            ("(?p :s/a ?v)", vec![format!("(a:1 :s/a {a:?})")]),
            ("(?p :s/a* ?v)", every),
        ] {
            assert_eq!(
                saved(rules, pattern).await?,
                (0, rows),
                "{rules:?} {pattern}"
            );
        }
    }
    Ok(())
}
