//! A thing takes the value of a one-valued relation from its parent, by a rule
//! that reads the relation it concludes (#1448). Passing the value along
//! decides nothing, so the rule closes no cycle with an absence test and
//! runs. One that decides on the value is still set aside, and reported.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = "(concept :p/lo :the app.p/lo :as integer)
(concept :p/up :the app.p/up :as entity)
(concept :rule/error :the dialog.rule/error :as text)";

const CHAIN: &str = "(assert (p:1 :p/lo 3)) (assert (p:2 :p/up p:1)) (assert (p:3 :p/up p:2))";

const VALUES: &str = "(select (?p :k/a ?v))";
const ERRORS: &str = "(select (?r :rule/error ?why))";

const BASE: &str = "(rule (deduce (?p :k/a ?t)) (?p :p/lo ?t))";
const STEP: &str = "(rule (deduce (?p :k/a ?t)) (?p :p/up ?q) (?q :k/a ?t))";

/// The type of `:k/a`, the rule that starts it and the rule that passes it
/// along, and what a thing whose `:p/lo` is 3 has.
const FORMS: [(&str, &str, &str, &str); 7] = [
    ("integer", BASE, STEP, "3"),
    (
        "integer",
        BASE,
        "(rule (deduce (?p :k/a ?t)) (?q :k/a ?t) (?p :p/up ?q))",
        "3",
    ),
    ("any", BASE, STEP, "3"),
    (
        "{:at integer}",
        "(rule (deduce (?p :k/a {:at ?t})) (?p :p/lo ?t))",
        STEP,
        "{:at 3}",
    ),
    (
        "{:at integer}",
        "(rule (deduce (?p :k/a {:at ?t})) (?p :p/lo ?t))",
        "(rule (deduce (?p :k/a {:at ?t})) (?p :p/up ?q) (?q :k/a {:at ?t}))",
        "{:at 3}",
    ),
    (
        "any",
        "(rule (deduce (?p :k/a {:at ?t})) (?p :p/lo ?t))",
        STEP,
        "{:at 3}",
    ),
    (
        "entity",
        "(rule (deduce (?p :k/a ?p)) (?p :p/lo ?t))",
        STEP,
        "p:1",
    ),
];

async fn opened(texts: &[&str]) -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    for text in texts {
        notebook.lands(text).await?;
    }
    Ok(notebook)
}

/// The rows of `:k/a` once each of `texts` is submitted, no rule set aside.
async fn values(texts: &[&str]) -> Result<Vec<String>> {
    let mut notebook = opened(texts).await?;
    let (errors, _) = notebook.submit(ERRORS).await?;
    anyhow::ensure!(errors.is_empty(), "{texts:?}: {errors:?}");
    Ok(notebook.submit(VALUES).await?.0)
}

/// Every form of the value and of the rule, over three generations, saved
/// in both orders and as one document.
#[dialog_common::test]
async fn it_takes_a_value_from_its_parent() -> Result<()> {
    for (kind, base, step, value) in FORMS {
        let claim = format!("(concept :k/a :the app.k/a :as {kind})");
        let rows: Vec<String> = (1..=3).map(|p| format!("(p:{p} :k/a {value})")).collect();
        for rules in [[base, step], [step, base]] {
            let apart = [CLAIMS, &claim, rules[0], rules[1], CHAIN];
            assert_eq!(values(&apart).await?, rows, "{apart:?}");
            let one = [CLAIMS, &claim, &rules.join("\n"), CHAIN].join("\n");
            assert_eq!(values(&[&one]).await?, rows, "{one}");
        }
    }
    Ok(())
}

/// Beside its parent's value a thing has the newest of the two, as any two
/// candidates of a relation of one value are elected.
#[dialog_common::test]
async fn it_has_the_newest_of_its_own_value_and_its_parents() -> Result<()> {
    let claim = "(concept :k/a :the app.k/a :as integer)";
    let own = "(assert (p:2 :p/lo 7))";
    let kept = [CLAIMS, claim, BASE, STEP, CHAIN, own];
    assert_eq!(
        values(&kept).await?,
        ["(p:1 :k/a 3)", "(p:2 :k/a 7)", "(p:3 :k/a 7)"]
    );
    let newer = [&kept[..], &["(assert (p:1 :p/lo 5))"]].concat();
    assert_eq!(
        values(&newer).await?,
        ["(p:1 :k/a 5)", "(p:2 :k/a 5)", "(p:3 :k/a 5)"]
    );
    Ok(())
}

/// Parents that form a loop: each has the value of the one that has one,
/// and none has any without.
#[dialog_common::test]
async fn it_takes_a_value_round_a_loop_of_parents() -> Result<()> {
    let claim = "(concept :k/a :the app.k/a :as integer)";
    let parents = "(assert (p:1 :p/up p:3)) (assert (p:2 :p/up p:1)) (assert (p:3 :p/up p:2))";
    let texts = [CLAIMS, claim, BASE, STEP, parents];
    assert_eq!(values(&texts).await?, Vec::<String>::new());
    let texts = [&texts[..], &["(assert (p:1 :p/lo 3))"]].concat();
    assert_eq!(
        values(&texts).await?,
        ["(p:1 :k/a 3)", "(p:2 :k/a 3)", "(p:3 :k/a 3)"]
    );
    Ok(())
}

/// A rule over the same cycle that decides on the value it reads (compares
/// it, joins on it, names it, reads it under `unless`) is refused. Where a
/// peer wrote it it is set aside and reported, and the relation answers
/// without it.
#[dialog_common::test]
async fn it_sets_aside_a_rule_that_decides_on_the_value() -> Result<()> {
    let claim = "(concept :k/a :the app.k/a :as integer)";
    for step in [
        "(rule (deduce (?p :k/a ?t)) (?p :p/up ?q) (?q :k/a ?t) (?t < 9))",
        "(rule (deduce (?p :k/a ?t)) (?p :p/up ?q) (?q :k/a ?t) (?q :p/lo ?t))",
        "(rule (deduce (?p :k/a 4)) (?p :p/up ?q) (?q :k/a 3))",
        "(rule (deduce (?p :k/a 4)) (?p :p/up ?q) (unless (?q :k/a 3)))",
    ] {
        let mut notebook = opened(&[CLAIMS, claim, BASE, CHAIN, step]).await?;
        let (errors, _) = notebook.submit(ERRORS).await?;
        assert_eq!(errors.len(), 1, "{step}: {errors:?}");
        assert!(errors[0].contains("absence test"), "{step}: {errors:?}");
        let (rows, _) = notebook.submit(VALUES).await?;
        assert_eq!(rows, ["(p:1 :k/a 3)"], "{step}");
    }
    Ok(())
}

/// A rule that counts up from the value it reads does so without end about
/// itself or round a loop of parents. Whether it ends is up to the facts, so
/// the read finds out: it leaves the rule out, answers without it, and the rule
/// is reported (#1482). One that puts the value in a record is refused when it
/// is saved (#1563), and the relation answers as before.
#[dialog_common::test]
async fn it_sets_aside_a_rule_that_makes_a_value_of_the_one_it_reads() -> Result<()> {
    let loops = "(assert (p:1 :p/lo 3)) (assert (p:1 :p/up p:2)) (assert (p:2 :p/up p:1))";
    let count = "({:of ?t :with 1} math-sum ?u)";
    for (kind, step) in [
        (
            "integer",
            &*format!("(rule (deduce (?p :k/a ?u)) (?p :p/up ?q) (?q :k/a ?t) {count})"),
        ),
        (
            "integer",
            &*format!("(rule (deduce (?p :k/a ?u)) (?p :k/a ?t) {count})"),
        ),
        (
            "any",
            "(rule (deduce (?p :k/a {:at ?t})) (?p :p/up ?q) (?q :k/a ?t))",
        ),
        (
            "any",
            "(rule (deduce (?p :k/a {:at {:at ?t}})) (?p :p/up ?q) (?q :k/a {:at ?t}))",
        ),
    ] {
        let claim = format!("(concept :k/a :the app.k/a :as {kind})");
        let mut notebook = opened(&[CLAIMS, &claim, BASE, loops]).await?;
        let aside = usize::from(kind == "integer");
        match notebook.lands(step).await {
            Ok(told) => assert!(aside == 1 && told.is_none(), "{step} is refused"),
            Err(refused) => assert!(
                aside == 0 && format!("{refused:#}").contains("deepens: "),
                "{step}: {refused:#}"
            ),
        }
        let (rows, _) = notebook.submit(VALUES).await?;
        assert_eq!(rows, ["(p:1 :k/a 3)"], "{step}");
        let (errors, _) = notebook.submit(ERRORS).await?;
        assert_eq!(errors.len(), aside, "{step}: {errors:?}");
        assert!(
            errors.iter().all(|error| error.contains("unsettled: ")),
            "{step}: {errors:?}"
        );
    }
    Ok(())
}

/// A rule that decides on the value and one that passes it along, over one
/// relation: a commit closing the cycle is refused. Where a peer wrote it the
/// first alone is set aside, in every order they are saved, in one document
/// as well as three, and whatever the relation and the
/// variables are named (rules saved together are told apart by a hash of what
/// they say).
#[dialog_common::test]
async fn it_keeps_a_rule_beside_one_that_decides() -> Result<()> {
    let decides = "(rule (deduce (?p :k/a ?t)) (?p :p/up ?q) (?q :k/a ?t) (?q :p/lo ?t))";
    for (relation, value) in [
        (":k/a", "?t"),
        (":k/b", "?t"),
        (":k/c", "?n"),
        (":a/z", "?a"),
        (":z/a", "?z"),
        (":m/size", "?size"),
    ] {
        let named = |text: &str| text.replace(":k/a", relation).replace("?t", value);
        let claim =
            format!("(concept {relation} :the app{}", relation.replace(':', ".")) + " :as integer)";
        let select = format!("(select (?p {relation} ?v))");
        let [base, step, decides] = [BASE, STEP, decides].map(named);
        for rules in [
            [&base, &step, &decides],
            [&base, &decides, &step],
            [&step, &base, &decides],
            [&step, &decides, &base],
            [&decides, &base, &step],
            [&decides, &step, &base],
        ] {
            let [one, two, three] = rules.map(String::as_str);
            let together = format!("{one}\n{two}\n{three}");
            for documents in [vec![one, two, three], vec![&*together]] {
                let mut notebook = opened(&[CLAIMS, &claim]).await?;
                let mut refused = false;
                for document in &documents {
                    refused |= notebook.lands(document).await?.is_none();
                }
                assert!(refused, "{documents:?}");
                notebook.submit(CHAIN).await?;
                let (errors, _) = notebook.submit(ERRORS).await?;
                assert_eq!(errors.len(), 1, "{documents:?}: {errors:?}");
                let (rows, _) = notebook.submit(&select).await?;
                assert_eq!(
                    rows,
                    ["p:1", "p:2", "p:3"].map(|thing| format!("({thing} {relation} 3)")),
                    "{documents:?}"
                );
            }
        }
    }
    Ok(())
}

/// Every order of `rules`.
fn orders<'a>(rules: &[&'a str]) -> Vec<Vec<&'a str>> {
    if rules.is_empty() {
        return vec![Vec::new()];
    }
    let mut every = Vec::new();
    for at in 0..rules.len() {
        let mut rest = rules.to_vec();
        let first = rest.remove(at);
        for order in orders(&rest) {
            every.push([vec![first], order].concat());
        }
    }
    every
}

/// Rules that make another value of the one they read, and one that passes it
/// along, over one relation: one that counts up a chain that ends is kept, and
/// counts the 3 of `p:2` to a 4, and one that puts the value in a record is
/// refused (#1563), and no other, in every order they are saved. In one
/// document as well, where a refusal saves none of it.
#[dialog_common::test]
async fn it_keeps_a_rule_beside_one_that_makes_a_value() -> Result<()> {
    let record = "(rule (deduce (?p :k/a {:at ?t})) (?p :p/w ?q) (?q :k/a ?t))";
    let other = "(rule (deduce (?p :k/a {:to ?t})) (?p :p/w ?q) (?q :k/a ?t))";
    let sum =
        "(rule (deduce (?p :k/a ?u)) (?p :p/w ?q) (?q :k/a ?t) ({:of ?t :with 1} math-sum ?u))";
    let facts = "(assert (p:3 :p/w p:2)) (assert (p:4 :p/up p:2)) (assert (p:2 :p/up p:1)) \
                 (assert (p:1 :p/lo 3))";
    for (kind, making) in [
        ("any", vec![record]),
        ("integer", vec![sum]),
        ("any", vec![record, other]),
    ] {
        let claims = format!(
            "(concept :k/a :the app.k/a :as {kind}) (concept :p/w :the app.p/w :as entity)"
        );
        for rules in orders(&[vec![BASE, STEP], making.clone()].concat()) {
            let together = rules.join("\n");
            for documents in [rules.clone(), vec![&*together]] {
                let mut notebook = opened(&[CLAIMS, &claims]).await?;
                let refused = |document: &str| kind == "any" && making.contains(&document);
                let whole = documents.len() == 1 && kind == "any";
                for document in &documents {
                    match notebook.lands(document).await {
                        Ok(_) => assert!(!whole && !refused(document), "{document}"),
                        Err(error) => assert!(
                            (whole || refused(document))
                                && format!("{error:#}").contains("deepens: "),
                            "{documents:?}: {document}: {error:#}"
                        ),
                    }
                }
                notebook.submit(facts).await?;
                let answered: &[(&str, u8)] = match (whole, kind) {
                    (true, _) => &[],
                    (_, "any") => &[("p:1", 3), ("p:2", 3), ("p:4", 3)],
                    _ => &[("p:1", 3), ("p:2", 3), ("p:3", 4), ("p:4", 3)],
                };
                let answered: Vec<String> = answered
                    .iter()
                    .map(|(thing, value)| format!("({thing} :k/a {value})"))
                    .collect();
                let (rows, _) = notebook.submit(VALUES).await?;
                assert_eq!(rows, answered, "{documents:?}");
                let (errors, _) = notebook.submit(ERRORS).await?;
                assert!(errors.is_empty(), "{documents:?}: {errors:?}");
            }
        }
    }
    Ok(())
}

/// A concept of one record a thing whose rule reads the record it writes makes
/// no value and decides on none: it is kept, and answers.
#[dialog_common::test]
async fn it_keeps_a_rule_that_writes_the_record_it_reads() -> Result<()> {
    let base = "(concept :k/n :the app.k/n :as {:left any}) (rule (deduce (?t :k/n {:left ?n})) (?t :k/o ?n))";
    let again = "(concept :k/n :the app.k/n :as {:left any}) (rule (deduce (?t :k/n {:left ?n})) (?t :k/n {:left ?n}))";
    let claims = "(concept :k/o :the app.k/o :as integer) (concept :rule/error :the dialog.rule/error :as text)";
    for rules in [[base, again], [again, base]] {
        let together = rules.join("\n");
        for documents in [rules.to_vec(), vec![&*together]] {
            // A rule that reads a concept nothing defines yet is refused.
            if documents[0] == again {
                continue;
            }
            let mut notebook = opened(&[claims, "(assert (t:1 :k/o 4))"]).await?;
            for document in &documents {
                notebook.submit(document).await?;
            }
            let (rows, _) = notebook.submit("(select (?t :k/n ?v))").await?;
            assert_eq!(rows, ["(t:1 :k/n {:left 4})"], "{documents:?}");
            let (errors, _) = notebook.submit(ERRORS).await?;
            assert!(errors.is_empty(), "{documents:?}: {errors:?}");
        }
    }
    Ok(())
}
