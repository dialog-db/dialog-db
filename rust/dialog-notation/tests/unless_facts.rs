//! One fact of several relations under `unless` leaves out what holds all
//! of them. Two premises leave out what holds either.

use std::collections::BTreeSet;

use anyhow::Result;
use dialog_notation::{Error, Step};

#[path = "support/asking.rs"]
mod asking;
use asking::asking;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[path = "support/driven.rs"]
mod driven;

const CLAIMS: &str = r#"
    (concept :m/go :the xyz.m/go :as text)
    (concept :m/a :the xyz.m/a :as any)
    (concept :m/c :the xyz.m/c :as any)
    (concept :m/n :the xyz.m/n :as natural)
    (concept :m/real :the xyz.m/real :as float)
    (concept :m/whole :the xyz.m/real :as integer)
    (concept :m/r :the xyz.m/r :as {:v any :w any})
    (concept :m/e :the xyz.m.e :as {keyword any})
    (concept :o/a :the other.o/a :as any)
    (concept :d/a :the xyz.d/a :as any)
    (concept :d/c :the xyz.d/c :as any)
    (rule (deduce (?t :d/a* ?v)) (?t :m/a* ?v))
    (rule (deduce (?t :d/c* ?v)) (?t :m/c* ?v))
    (concept :out/found :the xyz.out/found :as {:go text})
    (concept :out/rule :the xyz.out/rule :as boolean)
    (concept :out/effect :the xyz.out/effect :as boolean)
    (concept :out/induce :the xyz.out/induce :as boolean)
"#;

/// `t:1` holds the first of each pair, `t:2` the second and `t:3` both.
const FACTS: &str = r#"
    (assert (t:1 :m/a* 5)) (assert (t:1 :m/c* 8)) (assert (t:1 :o/a* 5))
    (assert (t:2 :m/a* 7)) (assert (t:2 :m/c* 3)) (assert (t:2 :o/a* 7))
    (assert (t:3 :m/a* 5)) (assert (t:3 :m/c* 3)) (assert (t:3 :o/a* 5))
    (assert (t:1 :m/r* {:v 8 :w 1})) (assert (t:1 :m/e* {:k 8}))
    (assert (t:2 :m/r* {:v 3 :w 1})) (assert (t:2 :m/e* {:k 3}))
    (assert (t:3 :m/r* {:v 3 :w 1})) (assert (t:3 :m/e* {:k 3}))
    (assert (t:3 :m/a* 6))
    (assert (t:1 :m/n 5)) (assert (t:2 :m/n 4)) (assert (t:3 :m/n 5))
    (assert (t:1 :m/real 5.5)) (assert (t:2 :m/real 4.5)) (assert (t:3 :m/real 5.0))
"#;

const GO: &str = r#"
    (assert (t:1 :m/go "k")) (assert (t:2 :m/go "k")) (assert (t:3 :m/go "k"))
"#;

/// The forms that hold premises: what each is written as over `unless`, and
/// what asks for the subjects it finds. What writes ends the match it acts on.
fn forms(unless: &str) -> [(&'static str, String, String); 5] {
    let body = format!(r#"(?x :m/go "k") (unless {unless})"#);
    let asked = |name: &str| format!("(?x :out/{name}* true)");
    [
        ("select", String::new(), asking(&body)),
        (
            "deduce",
            format!("(rule (deduce (?x :out/rule* true)) {body})"),
            asked("rule"),
        ),
        (
            "concept",
            format!("(rule (deduce (?x :out/found {{:go ?g}})) (?x :m/go ?g) {body})"),
            "(?x :out/found {:go _})".into(),
        ),
        (
            "effect",
            format!(
                r#"(rule @name :app/e (?x :m/go "k") (unless {unless}) (assert (?x :out/effect* true)) (retract (?x :m/go "k")))"#
            ),
            asked("effect"),
        ),
        (
            "induce",
            format!(
                r#"(induce {{:when #{{{body}}} :assert #{{(?x :out/induce* true)}} :retract #{{(?x :m/go "k")}}}})"#
            ),
            asked("induce"),
        ),
    ]
}

/// The subjects each row of `report` is of.
fn subjects(report: &[String]) -> BTreeSet<String> {
    report
        .iter()
        .filter_map(|row| row.trim_start_matches(['(', '[']).split([' ', ']']).next())
        .map(str::to_string)
        .collect()
}

/// What each form answers over the facts, or why it is refused.
async fn answered(unless: &str) -> Result<Vec<(&'static str, Result<BTreeSet<String>>)>> {
    let mut found = Vec::new();
    for (form, rule, ask) in forms(unless) {
        let mut notebook = Notebook::open().await?;
        notebook.submit(CLAIMS).await?;
        if !rule.is_empty()
            && let Err(error) = notebook.submitted(&rule).await
        {
            found.push((form, Err(error)));
            continue;
        }
        notebook.submit(FACTS).await?;
        notebook.submit(GO).await?;
        let answer = notebook.submitted(&ask).await;
        found.push((form, answer.map(|(report, _)| subjects(&report))));
    }
    Ok(found)
}

async fn leaves(unless: &str, expected: &[&str]) -> Result<()> {
    let expected: BTreeSet<String> = expected.iter().map(ToString::to_string).collect();
    for (form, answer) in answered(unless).await? {
        assert_eq!(answer?, expected, "{form}: (unless {unless})");
    }
    Ok(())
}

#[dialog_common::test]
async fn it_leaves_out_only_what_holds_every_relation_of_one_fact() -> Result<()> {
    for unless in [
        "(?x :m/a* 5 :m/c* 3)",
        "(?x :m/c* 3 :m/a* 5)",
        // Relations of two domains, derived ones, and one of each.
        "(?x :o/a* 5 :m/c* 3)",
        "(?x :d/a* 5 :d/c* 3)",
        "(?x :d/c* 3 :m/a* 5)",
        "(?x :m/a* 5 :d/c* 3 :o/a* 5)",
        // One relation twice.
        "(?x :m/a* 5 :m/a* 6)",
        "(?x :m/a* 6 :m/a* 5)",
    ] {
        leaves(unless, &["t:1", "t:2"]).await?;
    }
    // A blank asks only that the relation holds.
    leaves("(?x :m/a* 5 :m/c* _)", &["t:2"]).await?;
    leaves("(?x :m/c* (integer _) :m/a* 5)", &["t:2"]).await
}

/// A number is read through the type of its claim, so two claims of one
/// relation may both hold of one number, each with a value of its own.
#[dialog_common::test]
async fn it_reads_a_number_through_its_claim_beside_another_relation() -> Result<()> {
    for unless in ["(?x :m/n 5 :m/c* 3)", "(?x :m/c* 3 :m/n 5)"] {
        leaves(unless, &["t:1", "t:2"]).await?;
    }
    leaves("(?x :m/n 5 :m/a* 5)", &["t:2"]).await?;
    leaves("(?x :m/whole 5)", &["t:2"]).await?;
    for unless in ["(?x :m/whole 5 :m/real 5.5)", "(?x :m/real 5.5 :m/whole 5)"] {
        leaves(unless, &["t:2", "t:3"]).await?;
    }
    Ok(())
}

#[dialog_common::test]
async fn it_leaves_out_what_holds_either_of_two_premises() -> Result<()> {
    leaves("(?x :m/a* 5) (?x :m/c* 3)", &[]).await?;
    leaves("(?x :m/c* 3) (?x :m/a* 5)", &[]).await?;
    leaves("(?x :m/a* 5)", &["t:2"]).await?;
    // A fact of two beside a premise of its own.
    leaves("(?x :m/a* 5 :m/c* 3) (?x :m/a* 7)", &["t:1"]).await
}

#[dialog_common::test]
async fn it_reads_a_pattern_and_an_entry_beside_another_relation() -> Result<()> {
    for unless in [
        "(?x :m/a* 5 :m/r* {:v 3})",
        "(?x :m/r* {:v 3 :w _} :m/a* 5)",
        "(?x :m/a* 5 :m/e* {:k 3})",
        "(?x :m/e* {:k 3} :m/a* 5)",
        // An entry at any key.
        "(?x :m/e* {_ 3} :m/a* 5)",
    ] {
        leaves(unless, &["t:1", "t:2"]).await?;
    }
    // No two entries at any key are one key.
    leaves("(?x :m/a* 7) (?x :m/e* {_ 8})", &["t:3"]).await?;
    leaves("(?x :m/e* {_ 8}) (?x :m/e* {_ 7})", &["t:2", "t:3"]).await
}

/// A page's select kept standing answers what it answers asked anew, as the
/// relations come and go: with the `unless` in a rule it reads and in the
/// select itself, for few subjects and for as many as are read at once.
#[dialog_common::test]
async fn it_keeps_the_answer_current_as_a_relation_comes_and_goes() -> Result<()> {
    for others in [0, 40] {
        for ask in [
            "(?x :out/found {:go ?g})",
            "(query (deduce (my:row :my/row* [?x ?g])) (?x :m/go ?g) (unless (?x :m/a* 5 :m/c* 3)))",
            "(query (deduce (my:row :my/row* [?x ?g])) (?x :m/go ?g) (unless (?x :d/c* 3 :d/a* 5)))",
        ] {
            keeps_current(others, ask).await?;
        }
    }
    Ok(())
}

/// `ask`, kept standing and asked anew after each write, beside `others`
/// subjects of which every sixth holds both relations.
async fn keeps_current(others: usize, ask: &str) -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    notebook
        .submit(r#"(rule (deduce (?x :out/found {:go ?g})) (?x :m/go ?g) (unless (?x :m/a* 5 :m/c* 3)))"#)
        .await?;
    notebook.submit(FACTS).await?;
    notebook.submit(GO).await?;
    let mut facts = String::new();
    for at in 0..others {
        facts += &format!(r#"(assert (u:{at} :m/go "k"))"#);
        if at % 2 == 0 {
            facts += &format!("(assert (u:{at} :m/a* 5))");
        }
        if at % 3 == 0 {
            facts += &format!("(assert (u:{at} :m/c* 3))");
        }
    }
    if !facts.is_empty() {
        notebook.submit(&facts).await?;
    }
    let beside: Vec<String> = (0..others)
        .filter(|at| at % 6 != 0)
        .map(|at| format!("u:{at}"))
        .collect();
    let (query, _standing, mut subscription) = notebook.counted(ask)?;
    let mut kept: Vec<String> = Vec::new();
    for (write, expected) in [
        ("", vec!["t:1", "t:2"]),
        ("(retract (t:3 :m/c* 3))", vec!["t:1", "t:2", "t:3"]),
        ("(assert (t:1 :m/c* 3))", vec!["t:2", "t:3"]),
        ("(retract (t:1 :m/a* 5))", vec!["t:1", "t:2", "t:3"]),
        // Both relations of one subject in one write, and a new subject.
        (
            r#"(assert (t:2 :m/a* 5)) (assert (t:4 :m/go "k"))"#,
            vec!["t:1", "t:3", "t:4"],
        ),
        (
            "(assert (t:4 :m/c* 3)) (assert (t:4 :m/a* 5)) (retract (t:2 :m/c* 3))",
            vec!["t:1", "t:2", "t:3"],
        ),
    ] {
        if !write.is_empty() {
            notebook.submit(write).await?;
        }
        notebook.branch.refresh(&notebook.operator).await?;
        if let Some(delta) = subscription.poll(&notebook.operator).await? {
            for row in &delta.retracted {
                let gone = query.row(row)?.to_string();
                kept.retain(|row| *row != gone);
            }
            for row in &delta.asserted {
                kept.push(query.row(row)?.to_string());
            }
        }
        let expected: BTreeSet<String> = expected
            .into_iter()
            .map(str::to_string)
            .chain(beside.iter().cloned())
            .collect();
        let said = format!("{ask}, {others} others, after {write}");
        assert_eq!(kept.len(), expected.len(), "each once, {said}: {kept:?}");
        assert_eq!(subjects(&kept), expected, "kept, {said}");
        let (report, _) = notebook.submitted(ask).await?;
        assert_eq!(subjects(&report), expected, "asked, {said}");
    }
    Ok(())
}

/// Many candidates are read at once and few one by one: both leave out the
/// same.
#[dialog_common::test]
async fn it_leaves_out_the_same_of_few_and_of_many() -> Result<()> {
    for count in [15, 16, 60] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(CLAIMS).await?;
        let mut facts = String::new();
        for at in 0..count {
            facts.push_str(&format!(r#"(assert (t:{at} :m/go "k"))"#));
            if at % 2 == 0 {
                facts.push_str(&format!("(assert (t:{at} :m/a* 5))"));
            }
            if at % 3 == 0 {
                facts.push_str(&format!("(assert (t:{at} :m/c* 3))"));
            }
        }
        notebook.submit(&facts).await?;
        let expected: BTreeSet<String> = (0..count)
            .filter(|at| at % 6 != 0)
            .map(|at| format!("t:{at}"))
            .collect();
        for unless in ["(?x :m/a* 5 :m/c* 3)", "(?x :d/c* 3 :d/a* 5)"] {
            let (report, _) = notebook
                .submitted(&format!(
                    r#"(query (deduce (my:row :my/row* [?x])) (?x :m/go "k") (unless {unless}))"#
                ))
                .await?;
            assert_eq!(subjects(&report), expected, "{count}: {unless}");
        }
    }
    Ok(())
}

/// What an `unless` keeps is what the same fact does not find outside it,
/// for few subjects and for many, whoever holds the relations: a fact, a rule
/// of each, or one rule that concludes both.
#[dialog_common::test]
async fn it_keeps_what_the_fact_does_not_find() -> Result<()> {
    for many in [6, 15, 16, 40] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(CLAIMS).await?;
        notebook
            .submit(
                "(concept :b/a :the xyz.b/a :as any) (concept :b/c :the xyz.b/c :as any)
                 (deduce {:when #{(?t :m/a* ?v) (?t :m/c* ?w)} :assert #{(?t :b/a* ?v :b/c* ?w)}})",
            )
            .await?;
        let mut facts = String::new();
        for at in 0..many {
            let t = format!("s:{at}");
            facts += &format!(
                r#"(assert ({t} :m/go "k")) (assert ({t} :m/n {}))"#,
                at % 3 + 3
            );
            for (relation, value) in [
                ("a", ["5", "3", r#""5""#, "", "6.5"][at % 5]),
                ("c", ["3", "5", "4", r#""3""#, "", "3"][at % 6]),
            ] {
                if !value.is_empty() {
                    facts += &format!("(assert ({t} :m/{relation}* {value}))");
                }
            }
            facts += &format!("(assert ({t} :m/r* {{:v {} :w 1}}))", at % 4 + 2);
            // Stored beside what the rule of both concludes.
            if at % 4 == 0 {
                facts += &format!("(assert ({t} :b/c* 3))");
            }
        }
        notebook.submit(&facts).await?;
        for fact in [
            "(?x :m/a* 5 :m/c* 3)",
            "(?x :d/a* 5 :d/c* 3)",
            "(?x :d/a* 5 :m/c* 3)",
            "(?x :b/a* 5 :b/c* 3)",
            "(?x :b/a* 5 :m/c* 3)",
            "(?x :m/a* _ :m/c* _)",
            "(?x :b/a* _ :b/c* 3)",
            // A variable the subject binds, in one relation and in both.
            "(?x :m/a* ?n :m/c* 3)",
            "(?x :m/a* ?n :m/c* ?n)",
            r#"(?x :m/a* "5" :m/c* 4)"#,
            // A pattern beside another relation.
            "(?x :m/r* {:v 3} :m/a* 5)",
            "(?x :m/r* {:v ?n} :m/c* 3)",
            "(?x :m/r* {:v ?n} :m/c* ?n)",
        ] {
            let mut answers = Vec::new();
            for body in ["", fact, &format!("(unless {fact})")] {
                let select = format!(
                    r#"(query (deduce (my:row :my/row* [?x])) (?x :m/go "k") (?x :m/n ?n) {body})"#
                );
                answers.push(subjects(&notebook.submitted(&select).await?.0));
            }
            let [all, found, kept] = &answers[..] else {
                unreachable!("three selects")
            };
            assert_eq!(all.len(), many);
            assert_eq!(
                kept,
                &all.difference(found).cloned().collect(),
                "{many} subjects: (unless {fact})"
            );
        }
    }
    Ok(())
}

/// The order the relations are written in makes no other rule.
#[dialog_common::test]
async fn it_gives_one_rule_one_identity_in_every_order() -> Result<()> {
    let mut said = Vec::new();
    for unless in [
        "(?x :m/a* 5 :m/c* 3 :o/a* 5)",
        "(?x :o/a* 5 :m/c* 3 :m/a* 5)",
        "(?x :m/c* 3 :m/a* 5 :o/a* 5)",
    ] {
        let rule = format!(
            r#"{CLAIMS} (rule (deduce (?x :out/rule* true)) (?x :m/go "k") (unless {unless}))"#
        );
        let checked = driven::check(&dialog_notation::Analyzer::new()?, &rule).await?;
        assert!(checked.refusals().next().is_none(), "{unless}");
        let rules: Vec<String> = checked
            .steps()
            .iter()
            .filter_map(|step| match step {
                dialog_notation::Step::Deduce(rule) => Some(rule.this().to_string()),
                _ => None,
            })
            .collect();
        said.push(rules);
    }
    assert_eq!(said[0], said[1]);
    assert_eq!(said[0], said[2]);
    Ok(())
}

#[dialog_common::test]
async fn it_refuses_two_values_of_a_relation_that_holds_one() -> Result<()> {
    for unless in ["(?x :m/n 5 :m/n 6)", "(?x :m/n 6 :m/a* 5 :m/n 5)"] {
        for (form, answer) in answered(unless).await? {
            let error = answer.err().map(|error| error.downcast::<Error>());
            assert!(
                matches!(&error, Some(Ok(Error::Refused(why)))
                    if why.starts_with("5 and 6 are both read of one relation")),
                "{form}: {unless}: {error:?}"
            );
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_tells_two_large_whole_numbers_apart() -> Result<()> {
    // One float is nearest to both of the first two.
    for unless in [
        "(?x :m/n 9007199254740992 :m/n 9007199254740993)",
        "(?x :m/n 9007199254740993 :m/n 9007199254740992)",
    ] {
        for (form, answer) in answered(unless).await? {
            let error = answer.err().map(|error| error.downcast::<Error>());
            assert!(
                matches!(&error, Some(Ok(Error::Refused(why)))
                    if why.starts_with("9007199254740992 and 9007199254740993 are both read")),
                "{form}: {unless}: {error:?}"
            );
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_refuses_what_is_no_one_fact() -> Result<()> {
    for unless in [
        "(?x :m/a* 5 :m/c* (distinct #{3}))",
        "(?x :m/c* (distinct #{3}) :m/a* 5)",
    ] {
        for (form, answer) in answered(unless).await? {
            let error = answer.err().map(|error| error.downcast::<Error>());
            assert!(
                matches!(&error, Some(Ok(Error::Unsupported(_)))),
                "{form}: {unless}: {error:?}"
            );
        }
    }
    Ok(())
}

/// `(option …)` marks what a rule goes on without, and an `unless` goes on
/// with nothing: it is refused on one relation and on one of several.
#[dialog_common::test]
async fn it_refuses_a_field_that_may_be_missing() -> Result<()> {
    for unless in [
        "(?x :m/go (option _))",
        "(?x :m/go (option \"k\"))",
        "(?x :m/go (option _) :m/n 3)",
        "(?x :m/n 3 :m/go (option \"k\"))",
        "(?x :m/go (option _) :m/n (option _))",
    ] {
        for (form, answer) in answered(unless).await? {
            let error = answer.err().map(|error| error.downcast::<Error>());
            // A constant is refused for its mark, wherever it stands.
            let told = match unless.contains("\"k\"") {
                true => matches!(&error, Some(Ok(Error::MarksConstant(..)))),
                false => matches!(&error, Some(Ok(Error::Unsupported(_)))),
            };
            assert!(told, "{form}: {unless}: {error:?}");
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_says_that_a_layer_goes_with_one_relation() -> Result<()> {
    for (unless, word) in [
        ("(?x :m/a* 5 :m/c* 3 :in :memory)", ":in"),
        ("(?x :m/a* 5 :in :memory :m/c* 3)", ":in"),
        ("(?x :m/a* 5 :m/c* 3 :deduced false)", ":deduced"),
    ] {
        for (form, answer) in answered(unless).await? {
            let error = answer.err().map(|error| error.downcast::<Error>());
            assert!(
                matches!(&error, Some(Ok(Error::Modified(said))) if said == word),
                "{form}: {unless}: {error:?}"
            );
        }
    }
    Ok(())
}

/// A stored rule about syntax says one relation in an `unless`, so one whose
/// fact is of several is refused where it is written, in either order, and
/// one of each relation is taken.
#[dialog_common::test]
async fn it_refuses_a_fact_of_several_relations_in_a_rule_about_syntax() -> Result<()> {
    let rule = |unless: &str| {
        format!(
            "{CLAIMS} (rule (deduce (?f :syntax-expansion* `(_ :m/n ?n)))
                      (?f :syntax-form `(my/reads ?n)) {unless})"
        )
    };
    for unless in [
        "(unless (?f :m/a* 5 :m/c* 3))",
        "(unless (?f :m/c* 3 :m/a* 5))",
    ] {
        let checked = driven::check(&dialog_notation::Analyzer::new()?, &rule(unless)).await?;
        let refused: Vec<_> = checked.refusals().map(|said| &said.refusal).collect();
        assert!(
            matches!(refused.as_slice(), [Some(Error::Unsupported(why))]
                if why.contains("an `unless` of a rule about syntax holds one relation")),
            "{unless}: {refused:?}"
        );
    }
    let two = rule("(unless (?f :m/a* 5)) (unless (?f :m/c* 3))");
    let checked = driven::check(&dialog_notation::Analyzer::new()?, &two).await?;
    let refused: Vec<String> = checked.refusals().map(|said| format!("{said:?}")).collect();
    assert_eq!(refused, Vec::<String>::new());
    Ok(())
}

/// A session keeps what a view compiled to for the next check of it. What it
/// keeps answers for that `unless` alone: checked again the view is the same
/// rules, and with one of its facts changed, told apart or left out it is what
/// a session that never saw the first makes of it.
#[dialog_common::test]
async fn it_keeps_a_view_for_the_facts_of_its_own_unless() -> Result<()> {
    const CLAIMED: &str = r#"
        (concept :l/name :the xyz.l/name :as text)
        (concept :l/view :the xyz.l/view :as {:html any})
        (concept :i/list :the xyz.i/list :as entity)
        (concept :i/title :the xyz.i/title :as text)
        (concept :i/a :the xyz.i/a :as natural)
        (concept :i/c :the xyz.i/c :as natural)
    "#;
    const ITEMS: &str = r#"
        (assert (l:1 :l/name "L"))
        (assert (i:1 :i/list l:1 :i/title "first" :i/a 5 :i/c 8))
        (assert (i:2 :i/list l:1 :i/title "second" :i/a 7 :i/c 3))
        (assert (i:3 :i/list l:1 :i/title "both" :i/a 5 :i/c 3))
        (assert (i:4 :i/list l:1 :i/title "neither" :i/a 7 :i/c 8))
    "#;
    let view = |unless: &str| {
        format!(
            "(view/html (?l :l/view [:ul ... (distinct [:li ?t])]) (?l :l/name _) (?i :i/list ?l) \
             (?i :i/title ?t) {unless})"
        )
    };
    let cases = [
        (
            view("(unless (?i :i/a 5 :i/c 3))"),
            &["first", "second", "neither"][..],
        ),
        (
            view("(unless (?i :i/a 5 :i/c 8))"),
            &["second", "both", "neither"][..],
        ),
        (
            view("(unless (?i :i/a 5)) (unless (?i :i/c 3))"),
            &["neither"][..],
        ),
        (view("(unless (?i :i/a 5))"), &["second", "neither"][..]),
    ];
    let rules = |notebook: &mut Notebook, text: &str| -> Result<Vec<_>> {
        let checked = notebook.check(text);
        match checked.steps() {
            [Step::Shaped(shaped)] => Ok(shaped.stored.iter().map(|rule| rule.this()).collect()),
            _ => anyhow::bail!("{text}: {:?}", checked.diagnostics()),
        }
    };
    let mut alone = Vec::new();
    for (text, shown) in &cases {
        let mut notebook = Notebook::open().await?;
        notebook.submit(CLAIMED).await?;
        notebook.submit(ITEMS).await?;
        let first = rules(&mut notebook, text)?;
        assert_eq!(rules(&mut notebook, text)?, first, "{text}");
        alone.push(first);
        notebook.submit(text).await?;
        let mut page = notebook
            .page(
                "(l:1 :l/view {:html ?html})",
                dialog_html::StringHost::default(),
            )
            .await?;
        notebook.frame(&mut page).await?;
        let html = page.html.host().html();
        for title in ["first", "second", "both", "neither"] {
            assert_eq!(
                html.contains(&format!(">{title}<")),
                shown.contains(&title),
                "{title} by {text}: {html}"
            );
        }
    }
    for before in 0..cases.len() {
        for after in 0..cases.len() {
            assert_eq!(alone[before] == alone[after], before == after);
            let mut notebook = Notebook::open().await?;
            notebook.submit(CLAIMED).await?;
            rules(&mut notebook, &cases[before].0)?;
            let again = rules(&mut notebook, &cases[after].0)?;
            assert_eq!(
                again, alone[after],
                "{} after {}",
                cases[after].0, cases[before].0
            );
        }
    }
    Ok(())
}
