//! What a condition gathers only of what goes with another gathered value, the
//! names of those as old as the greatest age, is gathered of those alone
//! (#2873): by every word, in the head or after `=`, read by another condition
//! or not, and while a live select follows it.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context as _, Result};
use dialog_notation::compiler::check;
use dialog_notation::live::Live;
use dialog_notation::{Analyzer, Step};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMED: &str = "
    (concept :person/team :the app.person/team :as entity)
    (concept :person/age :the app.person/age :as natural)
    (concept :person/name :the app.person/name :as text)
    (concept :team/name :the app.team/name :as text)
    (concept :out/v :the app.out/v :as any)";

/// Ada is the youngest of the red team and first by name, and Bob and Cyd are
/// both the oldest.
const HELD: &str = r#"
    (assert (team:red :team/name "Red"))
    (assert (p:1 :person/team team:red :person/age 30 :person/name "Ada"))
    (assert (p:2 :person/team team:red :person/age 40 :person/name "Bob"))
    (assert (p:3 :person/team team:red :person/age 40 :person/name "Cyd"))"#;

/// The names `?n` of those as old as `?top`, the greatest age of the team.
const OLDEST: &str = "(?t :team/name _) (?p :person/team ?t) (?p :person/age ?age) \
    (?top = (max ?age)) (?who :person/team ?t) (?who :person/age ?top) (?who :person/name ?n)";

/// What a select of `:out/v` answers, asked and followed, under the rule of
/// `head` and `premises`, and once Dot, who is older, is of the team.
async fn answers(head: &str, premises: &str) -> Result<[Vec<String>; 2]> {
    let rule = format!("(rule (deduce (?t :out/v {head})) {premises})");
    let mut notebook = Notebook::open().await?;
    for forms in [CLAIMED, HELD, &rule] {
        notebook.submit(forms).await.context(rule.clone())?;
    }
    let select = "(?t :out/v ?v)";
    let query = notebook.select(select)?;
    let live = Live::new(notebook.branch.clone());
    let mut standing = live.standing(query)?;
    let mut found: [Vec<String>; 2] = Default::default();
    let dot = r#"(assert (p:4 :person/team team:red :person/age 50 :person/name "Dot"))"#;
    for (found, step) in found.iter_mut().zip([None, Some(dot)]) {
        if let Some(step) = step {
            notebook.submit(step).await?;
        }
        *found = notebook.submit(select).await?.0;
        let followed = standing.poll(&notebook.operator).await?;
        let followed: Vec<String> = (followed.into_iter().flatten())
            .map(|row| row.to_string())
            .collect();
        assert_eq!(followed, *found, "{rule}");
    }
    Ok(found)
}

#[dialog_common::test]
async fn it_gathers_what_goes_with_the_greatest_alone() -> Result<()> {
    for (word, of, two, one) in [
        ("min", "n", "\"Bob\"", "\"Dot\""),
        ("max", "n", "\"Cyd\"", "\"Dot\""),
        ("count", "who", "2", "1"),
        ("distinct", "n", "#{\"Bob\" \"Cyd\"}", "#{\"Dot\"}"),
    ] {
        let named = format!("{OLDEST} (?v = ({word} ?{of}))");
        let read = format!("{named} ({{:value ?v :default 0}} coalesce ?w)");
        let gathered = format!("({word} ?{of})");
        for (head, premises) in [
            // In the head, after `=`, and read by another condition.
            (gathered.as_str(), OLDEST),
            ("?v", &named),
            ("?w", &read),
            ("{:top ?top :v ?v}", &named),
            ("{:top ?top :v ?w}", &read),
        ] {
            let whole = |v: &str, top: u8| match head.starts_with('{') {
                true => vec![format!("(team:red :out/v {{:top {top} :v {v}}})")],
                false => vec![format!("(team:red :out/v {v})")],
            };
            let said = answers(head, premises).await?;
            assert_eq!(said, [whole(two, 40), whole(one, 50)], "{head} {premises}");
        }
    }
    Ok(())
}

/// One gathers of what goes with another, that of what goes with a third, and
/// what is compared with the greatest is told by it too.
#[dialog_common::test]
async fn it_gathers_of_one_after_another() -> Result<()> {
    let namesakes = format!(
        "{OLDEST} (?first = (min ?n)) (?same :person/team ?t) (?same :person/name ?first) \
         (?c = (count ?same)) (?c > 0)"
    );
    assert_eq!(
        answers("{:first ?first :n ?c}", &namesakes).await?,
        [
            vec!["(team:red :out/v {:first \"Bob\" :n 1})"],
            vec!["(team:red :out/v {:first \"Dot\" :n 1})"],
        ]
    );
    let younger = "(?t :team/name _) (?p :person/team ?t) (?p :person/age ?age) \
        (?top = (max ?age)) (?who :person/team ?t) (?who :person/age ?a) (?a < ?top) \
        (?c = (count ?who)) (?c > 0)";
    assert_eq!(
        answers("?c", younger).await?,
        [vec!["(team:red :out/v 1)"], vec!["(team:red :out/v 3)"]]
    );
    Ok(())
}

/// A rule that gathers and reads a float is one rule however the number is
/// written, `1` or `1.0`, as one that gathers nothing is.
#[dialog_common::test]
fn it_names_a_rule_alike_however_its_float_is_written() -> Result<()> {
    let weighed = "(concept :team/weight :the app.team/weight :as float)";
    let name = |head: &str, number: &str| -> Result<Vec<String>> {
        let rule = format!(
            "(rule (deduce (?t :out/v* {head})) (?p :person/team ?t) (?t :team/weight {number}))"
        );
        let checked = check(&Analyzer::new()?, &format!("{CLAIMED} {weighed} {rule}"));
        let steps = checked.steps();
        let names = steps.iter().flat_map(|step| match step {
            Step::Deduce(rule) => vec![rule.this().to_string()],
            Step::Shaped(rule) => rule.stored.iter().map(|it| it.this().to_string()).collect(),
            _ => vec![],
        });
        Ok(names.collect())
    };
    for head in ["?p", "(count ?p)", "(distinct ?p)"] {
        let one = name(head, "1")?;
        assert_eq!(one.len(), 1, "{head}");
        assert_eq!(one, name(head, "1.0")?, "{head}");
        assert_ne!(one, name(head, "1.5")?, "{head}");
    }
    Ok(())
}

/// Two that are each gathered only of what goes with the other are refused
/// where they are written.
#[dialog_common::test]
fn it_refuses_two_that_are_gathered_of_each_other() -> Result<()> {
    let rule = "(rule (deduce (?t :out/v {:top ?top :n ?c})) (?t :team/name _) \
        (?p :person/team ?t) (?p :person/age ?age) (?p :person/rank ?c) (?top = (max ?age)) \
        (?who :person/team ?t) (?who :person/age ?top) (?c = (count ?who)))";
    let ranked = "(concept :person/rank :the app.person/rank :as natural)";
    let checked = check(&Analyzer::new()?, &format!("{CLAIMED} {ranked} {rule}"));
    let refused: Vec<_> = checked.refusals().map(|one| one.message.clone()).collect();
    assert_eq!(refused.len(), 1, "{refused:?}");
    assert!(
        refused[0].contains("conclude one of them by a rule of its own"),
        "{refused:?}"
    );
    Ok(())
}

/// A rule whose gathers hang on no other is stored under the name it had before
/// one could (#2873), also where a gather in the head is of what goes with one
/// after `=`.
#[dialog_common::test]
fn it_names_rules_of_other_shapes_as_before() -> Result<()> {
    let members = "(?t :team/name _) (?p :person/team ?t)";
    let oldest = format!("{members} (?p :person/age ?age) (?top = (max ?age))");
    for (head, premises, name) in [
        (
            "?top",
            oldest.clone(),
            "deduce:1:GAVup7kzjVxNJpyPcdoZq2nkyuP6jeHvMhipoqwZkvMH",
        ),
        (
            "{:top ?top :n ?c}",
            format!("{oldest} (?c = (count ?p))"),
            "deduce:1:7ZjHJXVtn3FZD2G2P3uBEsWzZV49vn1sMLhzBCvYhMeJ",
        ),
        (
            "?c",
            format!("{members} (?c = (count ?p)) (?c > 0)"),
            "deduce:1:DoGScM7kXvHeZdigVxZFexYeZW2puH7BKmDfspqTqBqd",
        ),
        (
            "(count ?who)",
            format!("{oldest} (?who :person/team ?t) (?who :person/age ?top)"),
            "deduce:1:6dmZJ7fsSCVPuwKaGftvy61Lemn88SsuzkCBaiEqFJRU",
        ),
    ] {
        let rule = format!("(rule (deduce (?t :out/v {head})) {premises})");
        let checked = check(&Analyzer::new()?, &format!("{CLAIMED} {rule}"));
        let mut names = Vec::new();
        for step in checked.steps() {
            match step {
                Step::Deduce(rule) => names.push(rule.this().to_string()),
                Step::Shaped(rule) => {
                    names.extend(rule.stored.iter().map(|rule| rule.this().to_string()));
                }
                _ => {}
            }
        }
        assert_eq!(names, [name], "{rule}");
    }
    Ok(())
}
