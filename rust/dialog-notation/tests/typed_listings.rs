//! A read whose variable is typed by a listing, `(#[:done :todo] ?v)`
//! (#1311): it is one of the cases, whatever the claim it is read by
//! holds, and is chosen among them before a value is elected, as a value
//! of a type is.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Result, anyhow};
use dialog_corpus::{Composite, Value};
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Error, Step};

#[path = "support/asking.rs"]
mod asking;
use asking::asking;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = "(concept :c/a :the xyz.c/a :as #[:done :todo])
    (concept :c/a :the xyz.c/b :as #[:huge :vast])
    (concept :c/any :the xyz.c/any :as any)
    (concept :c/entity :the xyz.c/entity :as entity)
    (concept :c/keyword :the xyz.c/keyword :as keyword)
    (concept :c/text :the xyz.c/text :as text)
    (concept :c/one :the xyz.c/one :as any)
    (concept :c/r :the xyz.c/r :as {:m any :n (option any)})
    (concept :c/keyed :the xyz.c.keyed :as {text any})
    (concept :out/v :the xyz.out/v :as any)
    (concept :out/done :the xyz.out/done :as #[:done :todo])";

/// What `text` is refused with beside [`CLAIMS`], or the rules it is.
fn rules(text: &str) -> Result<Result<Vec<String>, Option<Error>>> {
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let claims = check(&analyzer, CLAIMS);
    if let Some(refused) = claims.refusals().next() {
        return Err(anyhow!("{}", refused.message));
    }
    analyzer.applied(&claims);
    let checked = check(&analyzer, text);
    if let Some(refused) = checked.refusals().next() {
        return Ok(Err(refused.refusal.clone()));
    }
    Ok(Ok(checked
        .steps()
        .iter()
        .filter_map(|step| match step {
            Step::Deduce(rule) => Some(rule.this().to_string()),
            _ => None,
        })
        .collect()))
}

async fn open(lines: &[&str]) -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    for line in lines {
        notebook
            .submit(line)
            .await
            .map_err(|error| error.context(line.to_string()))?;
    }
    Ok(notebook)
}

/// Of two claims of one name that both list cases, the one listing those
/// written is read, in whatever order they are written.
#[dialog_common::test]
fn it_reads_the_claim_that_lists_the_cases_written() -> Result<()> {
    let bare = rules("(rule (deduce (?t :out/v* ?v)) (?t :c/a* ?v))")?;
    assert!(matches!(bare, Err(Some(Error::Several(..)))), "{bare:?}");
    let one = rules("(rule (deduce (?t :out/v* ?v)) (?t :c/a* (#[:done :todo] ?v)))")?;
    let turned = rules("(rule (deduce (?t :out/v* ?v)) (?t :c/a* (#[:todo :done] ?v)))")?;
    let other = rules("(rule (deduce (?t :out/v* ?v)) (?t :c/a* (#[:vast :huge] ?v)))")?;
    assert!(one.is_ok(), "{one:?}");
    assert!(other.is_ok(), "{other:?}");
    assert_eq!(one, turned, "the order of the cases is not the rule's");
    assert_ne!(one, other);
    // Fewer cases are still the one's that lists them, and cases of both are
    // of neither.
    let fewer = rules("(rule (deduce (?t :out/v* ?v)) (?t :c/a* (#[:done] ?v)))")?;
    assert!(fewer.is_ok(), "{fewer:?}");
    let both = rules("(rule (deduce (?t :out/v* ?v)) (?t :c/a* (#[:done :huge] ?v)))")?;
    assert!(both.is_err(), "{both:?}");
    Ok(())
}

/// Read by a claim of `any`, `entity` or `keyword`, or a record's member,
/// the listed cases are answered and nothing else, in a select, a rule, a
/// concept and an effect; and what is read so may be written where the
/// claim lists the cases.
#[dialog_common::test]
async fn it_answers_the_listed_cases_only() -> Result<()> {
    for (read, stored) in [
        ("(?t :c/entity* (#[:done :todo] ?v))", ":c/entity* VALUE"),
        ("(?t :c/keyword* (#[:todo :done] ?v))", ":c/keyword* VALUE"),
        ("(?t :c/r* {:m (#[:done :todo] ?v)})", ":c/r* {:m VALUE}"),
        ("(?t :c/any (#[:done :todo] ?v))", ":c/any VALUE"),
    ] {
        let mut notebook = open(&[
            &format!("(rule (deduce (?t :out/v* ?v)) {read})"),
            &format!("(rule (deduce (?t :out/done* ?v)) {read})"),
            "(concept :k/v :the xyz.k/v :as {:v any})",
            &format!("(rule (deduce (?t :k/v* {{:v ?v}})) {read})"),
            &format!(
                "(rule {read} @name :app/e (unless (?t :c/one* ?v)) (assert (?t :c/one* ?v)))"
            ),
        ])
        .await?;
        for (at, case) in [(1, ":done"), (2, ":todo"), (3, ":huge"), (4, "e:1")] {
            notebook
                .submit(&format!(
                    "(assert (t:{at} {}))",
                    stored.replace("VALUE", case)
                ))
                .await?;
        }
        for (asked, said) in [
            (read.to_string(), None),
            ("(?t :out/v* ?v)".into(), Some(":out/v* VALUE")),
            ("(?t :out/done* ?v)".into(), Some(":out/done* VALUE")),
            ("(?t :k/v* ?v)".into(), Some(":k/v* {:v VALUE}")),
            ("(?t :c/one ?v)".into(), Some(":c/one VALUE")),
        ] {
            let said = said.unwrap_or(stored);
            let expected: Vec<String> = [(1, ":done"), (2, ":todo")]
                .iter()
                .map(|(at, case)| format!("(t:{at} {})", said.replace("VALUE", case)))
                .collect();
            let mut answers = notebook.submit(&asking(&asked)).await?.0;
            answers.sort();
            assert_eq!(answers, expected, "{read}: {asked}");
        }
    }
    Ok(())
}

/// A listing filters, whatever the claims of the attribute: another claim
/// that lists more stores a case the first does not, which a read through the
/// first answers no more than one that writes the listing, and a read through
/// a concept of `any` answers.
#[dialog_common::test]
async fn it_answers_no_case_another_claim_stored() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    for line in [
        "(concept :x/a :the xyz.x/a :as #[:done :todo])",
        "(concept :out/v :the xyz.out/v :as any)",
        "(concept :out/w :the xyz.out/w :as any)",
        "(concept :out/u :the xyz.out/u :as any)",
        "(concept :x/every :the xyz.x/a :as any)",
        "(rule (deduce (?t :out/v* ?v)) (?t :x/every* ?v))",
        "(rule (deduce (?t :out/u* ?v)) (?t :x/a* ?v))",
        "(rule (deduce (?t :out/w* ?v)) (?t :x/a* (#[:done :todo] ?v)))",
        "(concept :x/b :the xyz.x/a :as #[:done :huge])",
        "(assert (t:1 :x/b* :huge))",
        "(assert (t:1 :x/b* :done))",
    ] {
        notebook.submit(line).await?;
    }
    let mut bare = notebook.submit("(?t :out/v* ?v)").await?.0;
    bare.sort();
    assert_eq!(bare, ["(t:1 :out/v* :done)", "(t:1 :out/v* :huge)"]);
    for asked in [
        "(?t :out/w* ?v)",
        "(?t :out/u* ?v)",
        "(?t :x/a* ?v)",
        "(?t :x/a* (#[:done :todo] ?v))",
    ] {
        let answers = notebook.submit(asked).await?.0;
        assert_eq!(answers.len(), 1, "{asked}: {answers:?}");
        assert!(answers[0].ends_with(":done)"), "{asked}: {answers:?}");
    }
    Ok(())
}

/// A listing chooses among the candidates, before one is elected, and a
/// value written is compared with the elected one. Two replicas each wrote
/// a state of one card, and one is elected: whichever it is, the listing
/// of the other answers the other, and the other written answers nothing.
#[dialog_common::test]
async fn it_filters_before_the_election() -> Result<()> {
    let claims =
        "(concept :x/state :the xyz.x/state :as keyword) (concept :out/v :the xyz.out/v :as any)";
    let (mut main, mut other) = Notebook::open_two().await?;
    other.submit(claims).await?;
    other.submit("(assert (t:1 :x/state :draft))").await?;
    main.submit(claims).await?;
    main.submit("(assert (t:1 :x/state :published))").await?;
    for case in ["draft", "published"] {
        let rule =
            format!("(rule (deduce (?t :out/v* [:{case} ?v])) (?t :x/state (#[:{case}] ?v)))");
        main.submit(&rule).await?;
    }
    main.branch
        .set_upstream(&other.branch)
        .perform(&main.operator)
        .await?;
    main.branch
        .pull(dialog_repository::Download::MinimalRanges)
        .perform(&main.operator)
        .await?;

    let elected = main.submit("(?t :x/state ?v)").await?.0;
    assert_eq!(elected.len(), 1, "one is elected: {elected:?}");
    let mut passed = 0;
    for case in ["draft", "published"] {
        let listed = main
            .submit(&format!("(?t :x/state (#[:{case}] ?v))"))
            .await?
            .0;
        assert_eq!(listed, [format!("(t:1 :x/state :{case})")]);
        let written = main.submit(&format!("(?t :x/state :{case})")).await?.0;
        passed += written.len();
    }
    assert_eq!(passed, 1, "a value written finds the elected one alone");
    let derived = main.submit("(?t :out/v* ?v)").await?.0;
    assert_eq!(derived.len(), 2, "{derived:?}");
    Ok(())
}

/// A type written on a variable is the variable's, wherever it is read
/// (specification 002, "Types of a rule"): a bare read of it over another
/// relation is elected among the values of that type too, whatever order
/// the premises are in, and so is a variable `=` ties to it, which is the
/// same value. An author who means the current value reads it through a
/// relation of its own, whose rule types it by nothing.
#[dialog_common::test]
async fn it_types_a_variable_in_every_premise() -> Result<()> {
    let current = "(rule (deduce (?t :out/current* ?v)) (?t :c/one ?v))";
    for (body, expected) in [
        ("(?t :c/any (text ?v)) (?t :c/one ?v)", 1),
        ("(?t :c/one ?v) (?t :c/any (text ?v))", 1),
        ("(?t :c/any (text ?w)) (?t :c/one ?v) (?v = ?w)", 1),
        ("(?t :c/any (text ?v)) (?t :out/current* ?v)", 0),
        ("(?t :out/current* ?v) (?t :c/any (text ?v))", 0),
        ("(?t :c/any (text ?v)) (?t :out/current* ?w) (?v = ?w)", 0),
    ] {
        for rule_first in [true, false] {
            let mut notebook = open(&[
                "(concept :out/current :the xyz.out/current :as any)",
                current,
            ])
            .await?;
            let rule = format!("(rule (deduce (?t :out/v* ?v)) {body})");
            if rule_first {
                notebook.submit(&rule).await?;
            }
            for fact in [":c/any \"x\"", ":c/one \"x\"", ":c/one 5"] {
                notebook.submit(&format!("(assert (t:1 {fact}))")).await?;
            }
            if !rule_first {
                notebook.submit(&rule).await?;
            }
            let found = notebook.submit("(?t :out/v* ?v)").await?.0;
            assert_eq!(found.len(), expected, "{body}: {found:?}");
        }
    }
    Ok(())
}

/// A member that may be missing is one of the cases or missing: a record
/// holding a case not listed is not read, as one holding a value of
/// another type is not.
#[dialog_common::test]
async fn it_reads_a_member_that_may_be_missing() -> Result<()> {
    for typed in ["(option (#[:done] ?n))", "(option (text ?n))"] {
        let held = if typed.contains("text") {
            "\"x\""
        } else {
            ":done"
        };
        let mut notebook = open(&[
            &format!(
                "(rule (deduce (?t :out/v* ?v))
                   (?t :c/r* {{:m ?m :n {typed}}})
                   ({{:value ?n :default :none}} coalesce ?v))"
            ),
            &format!("(assert (t:1 :c/r* {{:m 1 :n {held}}}))"),
            "(assert (t:2 :c/r* {:m 1}))",
            "(assert (t:3 :c/r* {:m 1 :n :huge}))",
        ])
        .await?;
        let mut answers = notebook.submit("(?t :out/v* ?v)").await?.0;
        answers.sort();
        let expected = [
            format!("(t:1 :out/v* {held})"),
            "(t:2 :out/v* :none)".into(),
        ];
        assert_eq!(answers, expected, "{typed}");
    }
    Ok(())
}

/// Under `unless` a listing is what must not hold.
#[dialog_common::test]
async fn it_reads_a_listing_under_unless() -> Result<()> {
    let mut notebook = open(&[
        "(rule (deduce (?t :out/v* ?m)) (?t :c/one ?m) (unless (?t :c/entity* (#[:done :todo] _))))",
        "(assert (t:1 :c/one 1))",
        "(assert (t:2 :c/one 2))",
        "(assert (t:1 :c/entity* :done))",
        "(assert (t:2 :c/entity* :huge))",
    ])
    .await?;
    let answers = notebook.submit("(?t :out/v* ?v)").await?.0;
    assert_eq!(answers, ["(t:2 :out/v* 2)"]);
    Ok(())
}

/// A listing that no value of the claim fits, or that shares no case with
/// another of the same variable, is refused at the check, as is one that
/// lists a case the claim does not: it would answer nothing for it.
#[dialog_common::test]
fn it_refuses_a_listing_that_cannot_hold() -> Result<()> {
    for text in [
        "(rule (deduce (?t :out/v* ?v)) (?t :c/text* (#[:done] ?v)))",
        "(rule (deduce (?t :out/v* ?v)) (?t :out/done* (#[:done :huge] ?v)))",
    ] {
        let refused = rules(text)?;
        assert!(
            matches!(&refused, Err(Some(Error::Refused(said))) if said.contains("lists `:")),
            "{text}: {refused:?}"
        );
    }
    let mut said = Vec::new();
    for text in [
        "(rule (deduce (?t :out/v* ?v)) (?t :c/any (#[:done] ?v)) (?t :c/one (#[:todo] ?v)))",
        "(rule (deduce (?t :out/v* ?v)) (?t :c/one (#[:todo] ?v)) (?t :c/any (#[:done] ?v)))",
        "(rule (deduce (?t :out/v* ?v)) (?t :c/any (#[:done] ?v)) (?t :c/one (#[:todo] ?w)) (?v = ?w))",
        "(query (deduce (my:row :my/row* [?t ?v])) (?t :c/any (#[:done] ?v)) (?t :c/one (#[:todo] ?v)))",
    ] {
        let refused = rules(text)?;
        assert!(
            matches!(&refused, Err(Some(Error::Disjoint(_, _, listings)))
                if *listings == ["#[:done]", "#[:todo]"]),
            "{text}: {refused:?}"
        );
        said.push(refused);
    }
    assert_eq!(said[0], said[1], "the order of the premises is not said");
    Ok(())
}

/// Where every read of a variable may be missing, listings that share no case
/// still share that: a subject that has none of them is a match, and one that
/// has one is not. In any order of the premises, for two listings and three.
#[dialog_common::test]
async fn it_matches_what_is_missing_from_listings_that_share_no_case() -> Result<()> {
    let mut notebook = open(&[
        "(concept :m/ab :the xyz.m/a :as #[:a :b])
         (concept :m/cd :the xyz.m/c :as #[:c :d])
         (concept :m/ef :the xyz.m/e :as #[:e :f])",
        "(assert (s:none :c/text \"none\"))",
        "(assert (s:one :c/text \"one\"))",
        "(assert (s:one :m/ab :a))",
        "(assert (s:two :c/text \"two\"))",
        "(assert (s:two :m/ab :b))",
        "(assert (s:two :m/cd :c))",
    ])
    .await?;
    let reads = [
        "(?s :m/ab* (option ?v))",
        "(?s :m/cd* (option ?v))",
        "(?s :m/ef* (option ?v))",
    ];
    for order in [
        vec![0, 1],
        vec![1, 0],
        vec![0, 1, 2],
        vec![2, 1, 0],
        vec![1, 2, 0],
    ] {
        let body: Vec<&str> = order.iter().map(|at| reads[*at]).collect();
        let body = body.join(" ");
        let selected = notebook
            .submit(&format!(
                "(query (deduce (my:row :my/row* [?s ?u])) (?s :c/text ?u) {body})"
            ))
            .await?
            .0;
        assert_eq!(selected, ["[s:none \"none\"]"], "{body}");
    }
    notebook
        .submit(
            "(rule (deduce (?s :out/v* ?u))
                 (?s :c/text ?u) (?s :m/ab* (option ?v)) (?s :m/cd* (option ?w)) (?v = ?w))",
        )
        .await?;
    let derived = notebook.submit("(?s :out/v* ?u)").await?.0;
    assert_eq!(derived, ["(s:none :out/v* \"none\")"]);
    Ok(())
}

/// What is read as a listing may be written into a claim only where the
/// claim lists every case of it.
#[dialog_common::test]
fn it_checks_a_write_by_the_listing_read() -> Result<()> {
    let taken = rules("(rule (deduce (?t :out/done* ?v)) (?t :c/any (#[:done] ?v)))")?;
    assert!(taken.is_ok(), "{taken:?}");
    let refused = rules("(rule (deduce (?t :out/done* ?v)) (?t :c/any (#[:done :huge] ?v)))")?;
    assert!(
        matches!(
            &refused,
            Err(Some(Error::Unlisted(..) | Error::Mistyped(..)))
        ),
        "{refused:?}"
    );
    Ok(())
}

/// Anywhere but in the value of a read, an application of a list of
/// values is the ranked sentinel that is not built, and refused as before.
#[dialog_common::test]
fn it_refuses_a_listing_that_types_no_read() -> Result<()> {
    for text in [
        "(concept :k/v :the demo.k/v :as {:s any})
         (rule (deduce (?t :k/v* {:s (#[:done :todo] ?v)})) (?t :c/any ?v))",
        "(concept :k/v :the demo.k/v :as any) (rule (deduce (?t :k/v* (#[:done :todo] ?v))) (?t :c/any ?v))",
        "(?t :c/any ([1 2] ?v))",
        "(?t :c/any ([] ?v))",
        "(?t :c/any (#[:done :todo] :done))",
        "(?t :c/any ?v :in (#[:memory :session] ?l))",
    ] {
        let refused = rules(text)?;
        assert!(
            matches!(refused, Err(Some(Error::Unbuilt(..)))),
            "{text}: {refused:?}"
        );
    }
    Ok(())
}

/// A listing on its own, `(#[:done :todo] ?v)`, holds of a value that is one of
/// its cases, as `(text ?v)` holds of a text: in a select, a rule, a rule that
/// writes and under `unless`.
#[dialog_common::test]
async fn it_reads_a_listing_as_a_condition_of_its_own() -> Result<()> {
    let listed = "(#[:done :todo] ?v)";
    let facts = [
        "(concept :c/known :the xyz.c/known :as #[:todo :done :huge])",
        "(assert (t:1 :c/any :done :c/known :done))",
        "(assert (t:2 :c/any :huge :c/known :huge))",
        "(assert (t:3 :c/any \"x\" :c/known :todo))",
        "(assert (t:4 :c/any {:s :done}))",
    ];
    let mut notebook = open(&facts).await?;
    for (select, expected) in [
        (format!("(query (deduce (my:row :my/row* [?t])) (?t :c/any ?v) {listed})"), "[t:1]"),
        (format!("(query (deduce (my:row :my/row* [?t])) {listed} (?t :c/any ?v))"), "[t:1]"),
        (
            format!("(query (deduce (my:row :my/row* [?t])) (?t :c/any ?v) (unless {listed}))"),
            "[t:2] [t:3] [t:4]",
        ),
        (
            format!("(query (deduce (my:row :my/row* [?t])) (?t :c/any {{:s ?v}}) {listed})"),
            "[t:4]",
        ),
        (
            format!("(query (deduce (my:row :my/row* [?t])) (?t :c/any ?w) (?w = ?v) {listed})"),
            "[t:1]",
        ),
        (
            "(query (deduce (my:row :my/row* [?t])) (?t :c/known ?v) ((variant :done :todo) ?v))".into(),
            "[t:1] [t:3]",
        ),
        // The concept says the order, and the listing where it says none.
        (
            "(query (deduce (my:row :my/row* [?t])) (?t :c/known ?v) (#[:todo :done] ?v) (?v > :todo))".into(),
            "[t:1]",
        ),
        (
            format!("(query (deduce (my:row :my/row* [?t])) (?t :c/any ?v) {listed} (?v < :todo))"),
            "[t:1]",
        ),
        (
            "(query (deduce (my:row :my/row* {:m (max ?v)})) (?t :c/known ?v) (#[:todo :done] ?v))".into(),
            "{:m :done}",
        ),
    ] {
        let mut found = notebook.submit(&select).await?.0;
        found.sort();
        assert_eq!(found.join(" "), expected, "{select}");
    }
    for (rule, select, expected) in [
        (
            format!("(rule (deduce (?t :out/v* ?v)) (?t :c/any ?v) {listed})"),
            "(query (deduce (my:row :my/row* [?t])) (?t :out/v* _))",
            "[t:1]",
        ),
        (
            format!("(rule (deduce (?t :out/v* ?v)) (?t :c/any ?v) (unless {listed}))"),
            "(query (deduce (my:row :my/row* [?t])) (?t :out/v* _))",
            "[t:2] [t:3] [t:4]",
        ),
        (
            format!("(rule (deduce (?t :out/v* ?v)) (?t :c/any ?v) {listed} (?v < :todo))"),
            "(query (deduce (my:row :my/row* [?t])) (?t :out/v* _))",
            "[t:1]",
        ),
        // What it lists may be written where no more cases are taken.
        (
            format!(
                "(rule (?t :c/any ?v) {listed} (unless (?t :out/few ?v)) (assert (?t :out/few ?v)))"
            ),
            "(query (deduce (my:row :my/row* [?t])) (?t :out/few _))",
            "[t:1]",
        ),
    ] {
        // As it was written, and as it is shown.
        let mut written = rule.clone();
        for _ in 0..2 {
            let mut notebook =
                open(&["(concept :out/few :the xyz.out/few :as #[:todo :done])"]).await?;
            notebook.submit(&written).await?;
            for fact in facts {
                notebook.submit(fact).await?;
            }
            notebook.submit("(assert (t:5 :c/any 5))").await?;
            notebook.submit("(retract (t:5 :c/any 5))").await?;
            let mut found = notebook.submit(select).await?.0;
            found.sort();
            assert_eq!(found.join(" "), expected, "{written}");
            let forms = notebook
                .submit("(query (deduce (my:row :my/row* [?f])) (?r :syntax ?f))")
                .await?
                .0;
            let form = forms.iter().find(|form| form.starts_with("['(rule"));
            let form = form.ok_or_else(|| anyhow::anyhow!("{rule} is not shown: {forms:?}"))?;
            written = form["['".len()..form.len() - 1].to_string();
        }
        // What a rule writes into a choice is read as one, as it is with
        // `(text ?v)` and a text.
        let narrowed = rule.replace("(?t :c/any ?v)", &format!("(?t :c/any {listed})"));
        let shown = if select.contains(":out/few") {
            &narrowed
        } else {
            &rule
        };
        assert_eq!(&written, shown);
    }
    Ok(())
}

/// A listing on its own is refused where it could never hold, or lists what the
/// value never is, as one written where the value is read.
#[dialog_common::test]
fn it_refuses_a_listing_on_its_own_that_cannot_hold() -> Result<()> {
    let claims = "(concept :c/known :the xyz.c/known :as #[:todo :done]) \
                  (concept :c/word :the xyz.c/word :as text)";
    let refused = |body: &str| -> Result<Error> {
        let rule = format!("{claims} (rule (deduce (?t :out/v* ?t)) {body})");
        match rules(&rule)? {
            Err(Some(refused)) => Ok(refused),
            other => panic!("{body}: {other:?}"),
        }
    };
    for (body, why) in [
        (
            "(?t :c/known ?v) (#[:done :huge] ?v)",
            "lists `:huge`, and the value is #[:todo :done]",
        ),
        (
            "(?t :c/known ?v) (unless (#[:done :huge] ?v))",
            "lists `:huge`, and the value is #[:todo :done]",
        ),
        (
            "(?t :c/word ?v) (#[:done] ?v)",
            "lists `:done`, and the value is text",
        ),
    ] {
        let refused = refused(body)?;
        assert!(
            matches!(&refused, Error::Refused(said) if said.contains(why)),
            "{body}: {refused:?}"
        );
    }
    let orders = refused("(?t :c/known ?v) (#[:done :todo] ?v) (?v > :todo)")?;
    assert!(matches!(&orders, Error::RankedApart(..)), "{orders:?}");
    let apart = refused("(?t :c/any ?v) (#[:done] ?v) (#[:todo] ?v)")?;
    assert!(matches!(&apart, Error::Disjoint(..)), "{apart:?}");
    let blank = refused("(?t :c/any _) (#[:done] _)")?;
    assert!(matches!(&blank, Error::BlankInput(..)), "{blank:?}");
    Ok(())
}

/// In what is written nothing is read, so a listing there is refused with a
/// reason of its own, which says where it goes. Moved there, it is taken.
#[dialog_common::test]
fn it_says_that_a_listing_in_a_write_types_no_read() -> Result<()> {
    let listed = "(#[:done :todo] ?v)";
    let advised = "write `?v` here, and `(#[:done :todo] ?v)` in the premise that reads it";
    for text in [
        "(deduce {:when #{(?t :c/any READ)} :assert #{(?t :out/r* {:s WRITTEN})}})",
        "(deduce {:when #{(?t :c/any READ)} :assert #{(?t :out/v* WRITTEN)}})",
        "(rule (?t :c/any READ) @name :app/e (assert (?t :out/v* WRITTEN)))",
        "(rule (?t :c/any READ) @name :app/e (retract (?t :out/v* WRITTEN)))",
        "(induce {:when #{(?t :c/any READ)} :assert #{(?t :out/v* WRITTEN)}})",
        "(induce {:when #{(?t :c/any READ)} :retract #{(?t :out/v* WRITTEN)}})",
        "(view/html (?t :v/p [:p WRITTEN]) (?t :c/any READ))",
        "(view/html (?t :v/p [:p {:class WRITTEN} \"a\"]) (?t :c/any READ))",
    ] {
        let write = |written: &str, read: &str| {
            let rule = text.replace("WRITTEN", written).replace("READ", read);
            format!(
                "(concept :out/r :the xyz.out/r :as {{:s #[:done :todo]}}) \
                 (concept :v/p :the xyz.v/p :as {{:html any}}) {rule}"
            )
        };
        for read in ["?v", listed] {
            let refused = rules(&write(listed, read))?;
            assert!(
                matches!(&refused, Err(Some(Error::TypesNoRead(form, instead)))
                    if form == listed && instead == advised),
                "{text}: {refused:?}"
            );
        }
        // A blank names nothing to bind: the advice names a variable.
        let refused = rules(&write("(#[:done :todo] _)", "?v"))?;
        assert!(
            matches!(&refused, Err(Some(Error::TypesNoRead(form, instead)))
                if form == "(#[:done :todo] _)"
                    && instead == &advised.replace("write `?v` here", "write a variable here, `?v`")),
            "{text}: {refused:?}"
        );
        let moved = rules(&write("?v", listed))?;
        assert!(moved.is_ok(), "{text}: {moved:?}");
    }
    // A statement has no premise the listing could move to.
    for write in ["assert", "retract"] {
        for typed in [listed, "(#[:done :todo] _)"] {
            let refused = rules(&format!("({write} (t:1 :c/any {typed}))"))?;
            assert!(
                matches!(&refused, Err(Some(Error::TypesNoRead(form, instead)))
                    if form == typed && instead.contains("write the value here")),
                "{refused:?}"
            );
        }
        let moved = rules(&format!("({write} (t:1 :c/any :done))"))?;
        assert!(moved.is_ok(), "{moved:?}");
    }
    // A layer typed by a listing is not built, in a write as in a premise.
    for text in [
        "(assert (t:1 :out/v* 1 :in (#[:memory :session] ?l)))",
        "(induce {:when #{(?t :c/any ?v)} :assert #{(?t :out/v* ?v :in (#[:memory :session] ?l))}})",
        "(induce {:when #{(?t :c/any ?v :in (#[:memory :session] ?l))} :assert #{(?t :out/v* ?v)}})",
    ] {
        let refused = rules(text)?;
        assert!(
            matches!(&refused, Err(Some(Error::Unbuilt(..)))),
            "{text}: {refused:?}"
        );
    }
    Ok(())
}

/// The rule `text` is beside [`CLAIMS`].
fn compiled(text: &str) -> Result<dialog_query::DeductiveRule> {
    let mut analyzer = Analyzer::new()?;
    let landed = check(&analyzer, CLAIMS);
    analyzer.applied(&landed);
    let checked = check(&analyzer, text);
    checked
        .steps()
        .iter()
        .find_map(|step| match step {
            Step::Deduce(rule) => Some(rule.rule.clone()),
            _ => None,
        })
        .ok_or_else(|| anyhow!("no rule"))
}

/// Lands the definition `body` on `notebook`'s branch as a pull lands a peer's,
/// under the entity that names it, listed by what `rule` is listed by. Gives
/// that entity.
async fn arrived(
    notebook: &Notebook,
    rule: &dialog_query::DeductiveRule,
    body: &Value,
) -> Result<String> {
    use base58::ToBase58 as _;
    use dialog_corpus::Update as _;
    let entity = format!("deduce:1:{}", body.reference().as_bytes().to_base58());
    let mut listed = dialog_corpus::Changes::new();
    dialog_corpus::Statement::assert(rule.clone(), &mut listed);
    let mut changes = dialog_corpus::Changes::new();
    for change in listed.into_iter() {
        let dialog_corpus::Instruction::Assert(fact, cardinality) = change else {
            continue;
        };
        let is = match fact.is == rule.stored() {
            true => body.clone(),
            false => fact.is,
        };
        changes.associate(fact.the, entity.parse()?, is, cardinality);
    }
    dialog_repository::arrive(&notebook.branch, &notebook.operator, changes).await?;
    notebook.branch.refresh(&notebook.operator).await?;
    Ok(entity)
}

/// `value` with `listing` in the place of each list of cases a type is.
fn relisted(value: &Value, listing: &Value) -> Result<Value> {
    let Value::Composite(held) = value else {
        return Ok(value.clone());
    };
    let each = |items: Vec<Value>| -> Result<Vec<Value>> {
        items.iter().map(|item| relisted(item, listing)).collect()
    };
    let items = || held.items().collect::<Vec<_>>();
    Ok(match held {
        held if held.is_tuple() => listing.clone(),
        held if held.is_map() => Composite::map(
            (held.entries())
                .map(|(key, value)| Ok((key, relisted(&value, listing)?)))
                .collect::<Result<Vec<_>>>()?,
        )?
        .into(),
        held if held.is_set() => Composite::set(each(items())?)?.into(),
        _ => Composite::list(each(items())?)?.into(),
    })
}

/// The rules of `notebook`'s branch set aside as no rule, with why.
async fn invalid(notebook: &mut Notebook) -> Result<Vec<String>> {
    let read = "(concept :rule/invalid :the dialog.rule/invalid :as text)
                (?r :rule/invalid* ?why)";
    Ok(notebook.submit(read).await?.0)
}

/// As a peer: a rule reading by a listing answers the cases it lists on a
/// replica that has no claim for the relation it reads, as what it lists
/// is said by its own body.
#[dialog_common::test]
async fn it_answers_a_peers_rule_with_no_claim_for_its_relation() -> Result<()> {
    let rule = compiled("(rule (deduce (?t :out/v* ?v)) (?t :c/any (#[:done :todo] ?v)))")?;
    let mut notebook = Notebook::open().await?;
    notebook
        .submit("(concept :out/v :the xyz.out/v :as any) (concept :x/any :the xyz.c/any :as any)")
        .await?;
    for fact in ["t:1 :x/any :done", "t:2 :x/any :huge", "t:3 :x/any 5"] {
        notebook.submit(&format!("(assert ({fact}))")).await?;
    }
    arrived(&notebook, &rule, &rule.stored()).await?;
    let answers = notebook.submit("(?t :out/v* ?v)").await?.0;
    assert_eq!(answers, ["(t:1 :out/v* :done)"]);
    assert_eq!(invalid(&mut notebook).await?, Vec::<String>::new());
    Ok(())
}

/// As a peer: a body whose listing lists nothing, lists what is no entity,
/// lists its cases in another order or twice, or is no listing is set aside and
/// says why, and the branch opens, reads, writes and answers every other rule as
/// before.
#[dialog_common::test]
async fn it_sets_aside_a_peers_listing_that_is_none() -> Result<()> {
    let rule = compiled("(rule (deduce (?t :out/v* ?v)) (?t :c/any (#[:done :todo] ?v)))")?;
    let case = |name: &str| anyhow::Ok(Value::Entity(name.parse()?));
    let listed = |cases: Vec<Value>| anyhow::Ok(Value::from(Composite::tuple(cases)?));
    let (done, todo) = (case("done:")?, case("todo:")?);
    assert_eq!(
        relisted(&rule.stored(), &listed(vec![done.clone(), todo.clone()])?)?,
        rule.stored()
    );
    for listing in [
        listed(vec![])?,
        listed(vec![Value::String("done".into())])?,
        listed(vec![done.clone(), Value::UnsignedInt(1)])?,
        listed(vec![todo, done.clone()])?,
        listed(vec![done.clone(), done.clone()])?,
        done,
        Value::String("done".into()),
        Value::UnsignedInt(7),
    ] {
        let mut notebook = open(&[
            "(rule (deduce (?t :out/v* ?v)) (?t :c/one ?v))",
            "(assert (t:1 :c/one 1))",
            "(assert (t:2 :c/any :done))",
        ])
        .await?;
        let body = relisted(&rule.stored(), &listing)?;
        let entity = arrived(&notebook, &rule, &body).await?;
        let answers = notebook.submit("(?t :out/v* ?v)").await?.0;
        assert_eq!(answers, ["(t:1 :out/v* 1)"], "{listing:?}");
        notebook.submit("(assert (t:3 :c/one 3))").await?;
        let answers = notebook.submit("(?t :out/v* ?v)").await?.0;
        assert_eq!(answers.len(), 2, "{listing:?}: {answers:?}");
        let why = invalid(&mut notebook).await?;
        assert!(
            matches!(why.as_slice(), [why] if why.contains(&entity)),
            "{listing:?}: {why:?}"
        );
    }
    Ok(())
}

/// A rule reading by a listing answers the same installed before the facts
/// it reads and after them, in either order.
#[dialog_common::test]
async fn it_answers_alike_whatever_is_installed_first() -> Result<()> {
    let rule = "(rule (deduce (?t :out/v* ?v)) (?t :c/one (#[:done :todo] ?v)))";
    let facts = ["(assert (t:1 :c/one :done))", "(assert (t:2 :c/one 5))"];
    let mut after = open(&[facts[0], facts[1], rule]).await?;
    let mut before = open(&[rule, facts[1], facts[0]]).await?;
    let read = "(?t :out/v* ?v)";
    let answers = after.submit(read).await?.0;
    assert_eq!(answers, ["(t:1 :out/v* :done)"]);
    assert_eq!(before.submit(read).await?.0, answers);
    Ok(())
}

/// A select of several premises answers what a rule of the same premises
/// concludes. The two read their facts differently, a rule as facts and a
/// select as concepts, and a listing narrows both before the election: of
/// two replicas' cases, one of which is elected, each is answered.
#[dialog_common::test]
async fn it_answers_a_select_of_several_premises_as_a_rule() -> Result<()> {
    let (mut main, mut other) = Notebook::open_two().await?;
    let facts = |case: &str| {
        format!(
            "(assert (t:1 :c/any {case})) (assert (t:1 :c/r* {{:m 1 :n {case}}}))
             (assert (t:1 :c/entity* {case})) (assert (t:1 :c/keyed* {{\"k\" {case}}}))"
        )
    };
    other.submit(CLAIMS).await?;
    other.submit(&facts(":done")).await?;
    main.submit(CLAIMS).await?;
    main.submit(&facts(":todo")).await?;
    main.submit("(assert (t:1 :c/text* \"x\"))").await?;
    main.submit("(assert (t:2 :c/text* \"x\"))").await?;

    // Each body, and how many of `t:1` and `t:2` it holds of.
    let mut asked = Vec::new();
    for case in ["done", "todo"] {
        let listed = format!("(?t :c/any (#[:{case}] ?v))");
        asked.extend([
            (format!("(?t :c/text* _) {listed}"), 1),
            (format!("(?t :c/text* _) {listed} (?v = :{case})"), 1),
            (format!("(?t :c/text* _) (?t :c/entity* ?v) {listed}"), 1),
            (format!("(?t :c/text* _) {listed} (?t :c/entity* ?v)"), 1),
            (
                format!("(?t :c/text* _) (?t :c/any (#[:{case} :huge] ?v))"),
                1,
            ),
            ("(?t :c/text* _) (?t :c/any (#[:huge] ?v))".into(), 0),
            (
                format!("(?t :c/text* _) (unless (?t :c/any (#[:{case}] _)))"),
                1,
            ),
            (
                format!(
                    "(?t :c/text* _) (?t :c/r* {{:n (option (#[:{case} :huge] ?v))}}) (entity ?v)"
                ),
                1,
            ),
            (
                format!("(?t :c/text* _) (?t :c/keyed* {{\"k\" (#[:{case}] ?v)}})"),
                1,
            ),
            (
                "(?t :c/text* _) (?t :c/keyed* {\"k\" (#[:huge] _)})".into(),
                0,
            ),
            (
                format!("(?t :c/text* _) (?t :c/r* {{:m ?m :n (option (#[:{case}] ?v))}})"),
                1,
            ),
        ]);
    }
    for (at, (body, _)) in asked.iter().enumerate() {
        main.submit(&format!("(rule (deduce (?t :out/v* [{at}])) {body})"))
            .await?;
    }
    main.branch
        .set_upstream(&other.branch)
        .perform(&main.operator)
        .await?;
    main.branch
        .pull(dialog_repository::Download::MinimalRanges)
        .perform(&main.operator)
        .await?;

    for (at, (body, held)) in asked.iter().enumerate() {
        let selected = main.submit(&asking(body)).await?.0;
        let ruled = main.submit(&format!("(?t :out/v* [{at}])")).await?.0;
        assert_eq!(selected.len(), *held, "{body}: {selected:?}");
        assert_eq!(ruled.len(), *held, "{body}: {ruled:?}");
    }
    Ok(())
}

/// Two selects, and two rules, that list different cases are two, also
/// where nothing else reads the variable, which is then written as a blank.
#[dialog_common::test]
fn it_tells_listings_of_a_blank_apart() -> Result<()> {
    let mut analyzer = Analyzer::new()?;
    let claims = check(&analyzer, CLAIMS);
    if let Some(refused) = claims.refusals().next() {
        return Err(anyhow!("{}", refused.message));
    }
    analyzer.applied(&claims);
    for form in [
        "(query (deduce (my:row :my/row* [?t])) (?t :c/text* _) (?t :c/any (LISTING ?v)))",
        "(query (deduce (my:row :my/row* [?t])) (?t :c/text* _) (?t :c/any (LISTING _)))",
        "(query (deduce (my:row :my/row* [?t])) (?t :c/text* _) (?t :c/any _))",
        "(rule (deduce (?t :out/v* 1)) (?t :c/any (LISTING ?v)))",
        "(rule (deduce (?t :out/v* 1)) (?t :c/any (LISTING _)))",
    ] {
        let mut identities = Vec::new();
        for listing in ["#[:done]", "#[:huge]"] {
            let checked = check(&analyzer, &form.replace("LISTING", listing));
            assert!(checked.refusals().next().is_none(), "{form}");
            identities.extend(checked.steps().iter().filter_map(|step| match step {
                Step::Deduce(rule) => Some(rule.this().to_string()),
                Step::Query(query) => query.rules().last().map(|rule| rule.this().to_string()),
                _ => None,
            }));
        }
        assert_eq!(identities.len(), 2, "{form}");
        let listed = form.contains("LISTING");
        assert_eq!(identities[0] != identities[1], listed, "{form}");
    }
    Ok(())
}

/// What a listing or a type says is read whatever relation it is over
/// (written, deduced, deduced on a cycle of rules, a concept's member),
/// whether its variable is used elsewhere, used nowhere or a blank, and
/// within `unless` as outside it: a rule, a concept and a select hold of
/// the same facts.
#[dialog_common::test]
async fn it_reads_the_listing_of_a_variable_nothing_else_uses() -> Result<()> {
    let mut notebook = open(&[
        "(concept :c/n :the xyz.c/n :as any)",
        "(concept :c/m :the xyz.c/m :as any)",
        "(concept :c/next :the xyz.c/next :as entity)",
        "(concept :d/one :the xyz.d/one :as any)",
        "(concept :d/m :the xyz.d/m :as any)",
        "(concept :d/r :the xyz.d/r :as any)",
        "(concept :out/holds :the xyz.out/holds :as any)",
        "(rule (deduce (?t :d/one ?v)) (?t :c/one ?v))",
        "(rule (deduce (?t :d/m* ?v)) (?t :c/m* ?v))",
        "(rule (deduce (?t :d/r* ?v)) (?t :c/m* ?v))",
        "(rule (deduce (?t :d/r* ?v)) (?t :c/next* ?n) (?n :d/r* ?v))",
        "(concept :k/v :the demo.k/v :as {:v any}) (rule (deduce (?t :k/v* {:v ?v})) (?t :c/one ?v))",
        "(concept :k/d :the demo.k/d :as {:v any}) (rule (deduce (?t :k/d* {:v ?v})) (?t :d/one ?v))",
        "(assert (t:1 :c/n 1))",
        "(assert (t:1 :c/one :a))",
        "(assert (t:1 :c/any :a))",
        "(assert (t:1 :c/m* :a))",
        "(assert (t:1 :c/r* {:m :a}))",
        "(assert (t:1 :c/next* t:1))",
    ])
    .await?;
    let mut asked = Vec::new();
    for read in [
        "(?t :c/one V)",
        "(?t :c/m* V)",
        "(?t :c/r* {:m V})",
        "(?t :d/one V)",
        "(?t :d/m* V)",
        "(?t :d/r* V)",
        "(?t :k/v* {:v V})",
        "(?t :k/d* {:v V})",
    ] {
        for (kind, holds) in [
            ("#[:a :b]", true),
            ("#[:c]", false),
            ("entity", true),
            ("text", false),
        ] {
            for term in ["_", "?v"] {
                let read = read.replace('V', &format!("({kind} {term})"));
                asked.push((format!("(?t :c/n ?n) {read}"), holds));
                // A member under `unless` reads more than one premise.
                if !read.contains('{') {
                    let bound = "(?t :c/n ?n) (?t :c/any ?v)";
                    asked.push((format!("{bound} (unless {read})"), !holds));
                }
            }
        }
    }
    for (at, (body, _)) in asked.iter().enumerate() {
        notebook
            .submit(&format!(
                "(rule (deduce (?t :out/holds* [:rule {at}])) {body})"
            ))
            .await
            .map_err(|error| error.context(body.clone()))?;
        notebook
            .submit(&format!(
                "(concept :k/c{at} :the demo.k/c{at} :as {{:n any}})
                              (rule (deduce (?t :k/c{at}* {{:n ?n}})) {body})"
            ))
            .await
            .map_err(|error| error.context(body.clone()))?;
    }
    let held = notebook.submit("(?t :out/holds* ?at)").await?.0;
    let mut wrong = Vec::new();
    for (at, (body, holds)) in asked.iter().enumerate() {
        let rule = held.contains(&format!("(t:1 :out/holds* [:rule {at}])"));
        let concept = notebook.submit(&format!("(?t :k/c{at}* ?c)")).await?.0;
        let select = notebook.submit(&asking(body)).await?.0;
        for (form, found) in [
            ("rule", rule),
            ("concept", !concept.is_empty()),
            ("select", !select.is_empty()),
        ] {
            if found != *holds {
                wrong.push(format!("{form} {body}: {found}"));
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

/// Within `unless`, too, a listing chooses among the candidates before
/// one is elected: a rule and a select ask it alike. Two replicas each
/// wrote a case, and whichever is elected, the listing of either finds it.
#[dialog_common::test]
async fn it_filters_before_the_election_within_unless() -> Result<()> {
    let claims = "(concept :c/n :the xyz.c/n :as any) (concept :c/one :the xyz.c/one :as any)
        (concept :c/m :the xyz.c/m :as any) (concept :d/one :the xyz.d/one :as any)
        (concept :out/v :the xyz.out/v :as any) (rule (deduce (?t :d/one :a)) (?t :c/m* :a))
        (rule (deduce (?t :d/one :b)) (?t :c/m* :b))";
    let (mut main, mut other) = Notebook::open_two().await?;
    other.submit(claims).await?;
    other.submit("(assert (t:1 :c/one :a))").await?;
    main.submit(claims).await?;
    for line in [
        "(assert (t:1 :c/one :b))",
        "(assert (t:1 :c/n* :a))",
        "(assert (t:1 :c/n* :b))",
        "(assert (t:1 :c/m* :a))",
        "(assert (t:1 :c/m* :b))",
    ] {
        main.submit(line).await?;
    }
    main.branch
        .set_upstream(&other.branch)
        .perform(&main.operator)
        .await?;
    main.branch
        .pull(dialog_repository::Download::MinimalRanges)
        .perform(&main.operator)
        .await?;
    let mut at = 0;
    for (case, rest) in [("a", "b"), ("b", "a")] {
        for relation in ["c", "d"] {
            for (term, expected) in [("?v", vec![rest]), ("_", vec![])] {
                at += 1;
                let body =
                    format!("(?t :c/n* ?v) (unless (?t :{relation}/one (#[:{case}] {term})))");
                main.submit(&format!("(rule (deduce (?t :out/v* [{at} ?v])) {body})"))
                    .await?;
                let rule = main.submit(&format!("(?t :out/v* [{at} ?v])")).await?.0;
                let expected: Vec<String> = expected
                    .iter()
                    .map(|held| format!("(t:1 :out/v* [{at} :{held}])"))
                    .collect();
                assert_eq!(rule, expected, "rule: {body}");
                let select = main.submit(&asking(&body)).await?.0;
                assert_eq!(select.len(), expected.len(), "select: {body}: {select:?}");
            }
        }
    }
    Ok(())
}

/// A rule on a cycle that reads its own relation by a listing or a type
/// follows what it lists only, whether the variable is a blank or named.
#[dialog_common::test]
async fn it_reads_a_listing_within_a_cycle_of_rules() -> Result<()> {
    for (kind, holds) in [("#[:a]", true), ("#[:c]", false), ("text", false)] {
        for term in ["_", "?v"] {
            let mut notebook = open(&[
                "(concept :c/m :the xyz.c/m :as any)",
                "(concept :c/next :the xyz.c/next :as entity)",
                "(concept :d/r :the xyz.d/r :as any)",
                "(rule (deduce (?t :d/r* ?v)) (?t :c/m* ?v))",
                &format!(
                    "(rule (deduce (?t :d/r* 1)) (?t :c/next* ?n) (?n :d/r* ({kind} {term})))"
                ),
                "(assert (t:1 :c/m* :a))",
                "(assert (t:2 :c/next* t:1))",
            ])
            .await?;
            let found = notebook.submit("(?t :d/r* 1)").await?.0;
            assert_eq!(!found.is_empty(), holds, "({kind} {term}): {found:?}");
        }
    }
    Ok(())
}

/// Within `unless`, a type that the constant its variable is tied to is not
/// of makes the premise find nothing, so the `unless` leaves nothing out:
/// refused, as a type outside it is that the constant is not of (the
/// maintainer, 2026-12-22, on #1171: "in every spelling").
#[dialog_common::test]
async fn it_refuses_an_unless_that_reads_another_type_than_the_constant() -> Result<()> {
    for (constant, kind) in [("1", "text"), (":a", "#[:b :z]"), ("\"x\"", "entity")] {
        let tied = format!("(?t :c/any ?n) (?v = {constant}) (unless (?t :c/one ({kind} ?v)))");
        let effect = tied.replacen("?n)", "?n) @name :app/e", 1);
        for document in [
            asking(&tied),
            format!("(rule (deduce (?t :out/v* ?v)) {tied})"),
            format!(
                "(concept :k/v :the xyz.k/v :as {{:v any}}) (rule (deduce (?t :k/v* {{:v ?v}})) {tied})"
            ),
            format!("(rule {effect} (assert (?t :out/v* ?v)))"),
        ] {
            let refused = rules(&document)?;
            assert!(
                matches!(&refused, Err(Some(Error::Refused(why)))
                    if why.contains(&format!("`{constant}` is no "))),
                "{document}: {refused:?}"
            );
        }
        let positive = format!(
            "(deduce {{:when #{{(?v = {constant}) (?t :c/one ({kind} ?v))}} :assert #{{(?t :out/v* ?v)}}}})"
        );
        assert!(
            matches!(rules(&positive)?, Err(Some(Error::Refused(_)))),
            "{positive}"
        );
    }
    Ok(())
}

/// Where a listing reaches and where it does not. On a member of a record
/// it is asked before the record is elected, as a member's type is (#1753);
/// one outside `unless` is asked within it too, so the read there fails
/// where it would hold outside (#1851), and one within it types nothing
/// outside. A rule and a select agree on each.
#[dialog_common::test]
async fn it_elects_a_record_by_its_member_and_within_unless_by_the_listing_outside() -> Result<()> {
    let claims = "(concept :c/n :the xyz.c/n :as any) (concept :c/one :the xyz.c/one :as any)
        (concept :c/r :the xyz.c/r :as {:m any}) (concept :out/v :the xyz.out/v :as any)";
    let (mut main, mut other) = Notebook::open_two().await?;
    for (notebook, case) in [(&mut other, "a"), (&mut main, "b")] {
        notebook.submit(claims).await?;
        notebook
            .submit(&format!("(assert (t:1 :c/one :{case}))"))
            .await?;
        notebook
            .submit(&format!("(assert (t:1 :c/r {{:m :{case}}}))"))
            .await?;
    }
    for case in ["a", "b"] {
        main.submit(&format!("(assert (t:1 :c/n* :{case}))"))
            .await?;
    }
    main.branch
        .set_upstream(&other.branch)
        .perform(&main.operator)
        .await?;
    main.branch
        .pull(dialog_repository::Download::MinimalRanges)
        .perform(&main.operator)
        .await?;
    let one = main.submit("(?t :c/one ?v)").await?.0;
    let record = main.submit("(?t :c/r ?v)").await?.0;
    assert_eq!((one.len(), record.len()), (1, 1), "{one:?} {record:?}");
    let mut at = 0;
    for case in ["a", "b"] {
        let elected = one[0].contains(&format!(":{case})"));
        for (body, holds) in [
            (format!("(?t :c/r {{:m (#[:{case}] ?v)}})"), true),
            (format!("(?t :c/n* (#[:{case}] ?v)) (?t :c/one ?v)"), true),
            (
                format!("(?t :c/n* (#[:{case}] ?v)) (unless (?t :c/one ?v))"),
                false,
            ),
            (
                format!("(?t :c/one ?v) (unless (?t :c/n* (#[:{case}] ?v)))"),
                !elected,
            ),
        ] {
            at += 1;
            main.submit(&format!("(rule (deduce (?t :out/v* {at})) {body})"))
                .await?;
            let rule = main.submit(&format!("(?t :out/v* {at})")).await?.0;
            assert_eq!(!rule.is_empty(), holds, "rule: {body}");
            let select = main.submit(&asking(&body)).await?.0;
            assert_eq!(!select.is_empty(), holds, "select: {body}: {select:?}");
        }
    }
    Ok(())
}

/// A concept whose claim is of `any` gives its value no type, so a rule that
/// writes one into a claim that lists cases reads it by those cases (#1257):
/// it is the rule with the listing written on what is read, for a member and
/// for a plain value, and a definition that comes later brings in no other case.
#[dialog_common::test]
async fn it_reads_the_cases_of_a_concept_claimed_as_any() -> Result<()> {
    for (head, bare, read) in [
        ("(?t :k/w* ?v)", "(?t :k/w* ?v)", "(?t :k/w* (TYPE ?v))"),
        (
            "(?t :k/w* {:v ?v})",
            "(?t :k/w* {:v ?v})",
            "(?t :k/w* {:v (TYPE ?v)})",
        ),
    ] {
        let claim = format!(
            "(concept :k/w :the xyz.k/w :as {})",
            head["(?t :k/w* ".len()..head.len() - 1].replace("?v", "any")
        );
        let first = format!("{claim} (rule (deduce {head}) (?t :c/entity* ?v))");
        let listed = read.replace("TYPE", "#[:done :todo]");
        let written = |read: &str| {
            rules(&format!(
                "{first} (rule (deduce (?t :out/done* ?v)) {read})"
            ))
        };
        let (plain, typed) = (written(bare)?, written(&listed)?);
        assert!(matches!(&plain, Ok(rules) if rules.len() == 2), "{plain:?}");
        assert_eq!(plain.ok(), typed.ok(), "{bare}");
        let keyword = read.replace("TYPE", "keyword");
        let mut notebook = open(&[
            &first,
            &format!("(rule (deduce (?t :out/done* ?v)) {listed})"),
            &format!("(rule (deduce (?t :out/v* ?v)) {keyword})"),
            &format!("(rule (deduce {head}) (?t :c/any ?v))"),
            "(assert (t:1 :c/entity* :done))",
            "(assert (t:2 :c/entity* :huge))",
            "(assert (t:3 :c/any :todo))",
            "(assert (t:4 :c/any \"todo\"))",
        ])
        .await?;
        let mut done = notebook.submit("(?t :out/done* ?v)").await?.0;
        done.sort();
        assert_eq!(
            done,
            ["(t:1 :out/done* :done)", "(t:3 :out/done* :todo)"],
            "{listed}"
        );
        let mut found = notebook.submit("(?t :out/v* ?v)").await?.0;
        found.sort();
        assert_eq!(
            found,
            [
                "(t:1 :out/v* :done)",
                "(t:2 :out/v* :huge)",
                "(t:3 :out/v* :todo)"
            ],
            "{keyword}"
        );
    }
    Ok(())
}

/// A type within `unless` leaves the reads outside it as they are, also
/// where `=` ties its variable to a constant: a value written out is asked
/// of its own type's candidates there, and the type is asked within. The
/// subject holds a text beside the entity, and the text is elected.
#[dialog_common::test]
async fn it_reads_outside_unless_as_without_the_type_within() -> Result<()> {
    let mut notebook = open(&[
        "(concept :c/entry :the xyz.c.entry :as {text any})",
        "(concept :c/v :the xyz.c/v :as any)",
        "(concept :c/no :the xyz.c/no :as any)",
        "(assert (t:1 :c/v :a))",
        "(assert (t:1 :c/v \"a\"))",
        "(assert (t:1 :c/entry {\"k\" :a}))",
        "(assert (t:1 :c/entry {\"k\" \"a\"}))",
        "(assert (t:1 :c/one :b))",
        "(assert (t:2 :c/v :a))",
        "(assert (t:2 :c/v \"a\"))",
        "(assert (t:2 :c/entry {\"k\" :a}))",
        "(assert (t:2 :c/entry {\"k\" \"a\"}))",
        "(assert (t:2 :c/one :a))",
    ])
    .await?;
    let elected = notebook.submit("(?t :c/v ?v)").await?.0;
    assert!(
        elected.iter().all(|row| row.contains("\"a\"")),
        "{elected:?}"
    );
    let mut wrong = Vec::new();
    let mut at = 0;
    for read in ["(?t :c/v ?v)", "(?t :c/entry {\"k\" ?v})"] {
        for tie in ["(?v = :a)", "(:a = ?v)", "(?v = ?w) (?w = :a)"] {
            for kind in ["(#[:a :c] ?v)", "(keyword ?v)", "(entity ?v)", "?v"] {
                for optional in ["", "(?t :c/no (option ?o))"] {
                    let unless = format!("(unless (?t :c/one {kind}))");
                    let forms = [
                        format!("{read} {tie} {unless} {optional}"),
                        format!("{unless} {optional} {tie} {read}"),
                    ];
                    for body in forms {
                        at += 1;
                        let lines = [
                            format!("(rule (deduce (?t :out/v* [{at} ?v])) {body})"),
                            format!("(concept :k/c{at} :the xyz.k/c{at} :as {{:v any}})"),
                            format!("(rule (deduce (?t :k/c{at} {{:v ?v}})) {body})"),
                        ];
                        for line in &lines {
                            if let Err(why) = notebook.submit(line).await {
                                wrong.push(format!("{line}: {why:#}"));
                            }
                        }
                        for select in [
                            format!("(?t :out/v* [{at} ?v])"),
                            format!("(?t :k/c{at} {{:v ?v}})"),
                            asking(&format!("{read} {}", body.replacen(read, "", 1))),
                        ] {
                            let rows = match notebook.submit(&select).await {
                                Ok(rows) => rows.0,
                                Err(why) => vec![format!("{why:#}")],
                            };
                            let right = matches!(rows.as_slice(), [row]
                                if row[1..].starts_with("t:1"));
                            if !right {
                                wrong.push(format!("{select} [{body}]: {rows:?}"));
                            }
                        }
                    }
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

/// The rule is one, whichever way its variable is tied to the constant and
/// in whatever order its premises are written, or is refused alike where the
/// type it writes is not the constant's.
#[dialog_common::test]
fn it_is_one_rule_however_unless_and_its_constant_are_written() -> Result<()> {
    for (kind, fits) in [
        ("(#[:a :c] ?v)", true),
        ("?v", true),
        ("(keyword ?v)", true),
        ("(#[:c] ?v)", false),
        ("(text ?v)", false),
    ] {
        let mut found = std::collections::BTreeSet::new();
        for (tie, unless) in [
            ("(?v = :a)", kind.to_string()),
            ("(:a = ?v)", kind.to_string()),
            ("(?v = ?w) (?w = :a)", kind.to_string()),
            ("(?v = ?w) (?w = :a)", kind.replace("?v", "?w")),
            ("(?a = :a) (?v = ?a)", kind.replace("?v", "?a")),
        ] {
            let unless = format!("(unless (?t :c/one {unless}))");
            for body in [
                format!("(?t :c/any ?v) {tie} {unless}"),
                format!("{unless} {tie} (?t :c/any ?v)"),
                format!("{tie} (?t :c/any ?v) {unless}"),
            ] {
                let rule = format!("(rule (deduce (?t :out/v* ?v)) {body})");
                match rules(&rule)? {
                    Ok(identities) if fits => found.extend(identities),
                    Err(Some(Error::Refused(why))) if !fits => found.extend([why]),
                    other => panic!("{rule}: {other:?}"),
                }
            }
        }
        assert_eq!(found.len(), 1, "{kind}: {found:?}");
    }
    Ok(())
}

/// A variable a type is written on outside `unless` keeps its `=`, and the
/// rule is one whichever side the constant is written on.
#[dialog_common::test]
fn it_is_one_rule_whichever_side_the_constant_is_on() -> Result<()> {
    for (read, constant) in [
        ("(text ?v)", "\"t\""),
        ("(#[:a :b] ?v)", ":a"),
        ("(keyword ?v)", ":a"),
    ] {
        let of = |tie: String| {
            rules(&format!(
                "(rule (deduce (?t :out/v* ?v)) (?t :c/any {read}) {tie})"
            ))
        };
        let one = of(format!("(?v = {constant})"))?;
        assert!(
            matches!(&one, Ok(found) if found.len() == 1),
            "{read}: {one:?}"
        );
        for tie in [
            format!("({constant} = ?v)"),
            format!("({constant} = ?w) (?w = ?v)"),
        ] {
            assert_eq!(
                one.as_ref().ok(),
                of(tie.clone())?.as_ref().ok(),
                "{read} {tie}"
            );
        }
    }
    Ok(())
}

/// A premise of an `induce` and of a view is typed by a listing as one of a
/// `deduce` is: each answers for the cases listed, and under `unless` for
/// the others.
#[dialog_common::test]
async fn it_reads_a_listing_in_an_induce_and_in_a_view() -> Result<()> {
    let facts = "(assert (t:1 :c/any :done)) (assert (t:2 :c/any :huge)) (assert (t:3 :c/any 7))
        (assert (t:1 :c/text* \"a\")) (assert (t:2 :c/text* \"b\")) (assert (t:3 :c/text* \"c\"))";
    let read = "(?t :c/text* _)";
    let listed = "(?t :c/any (#[:done :todo] _))";
    let view = "(concept :v/p :the xyz.v/p :as {:html any}) (view/html (?t :v/p [:p \"x\"])";
    let (seen, page) = ("(?t :out/v* :seen)", "(?t :v/p _)");
    for (rule, select, answered) in [
        (
            format!("(rule (deduce (?t :out/v* :seen)) {read} {listed})"),
            seen,
            &["t:1"][..],
        ),
        (
            format!("(induce {{:when #{{{read} {listed}}} :assert #{{(?t :out/v* :seen)}}}})"),
            seen,
            &["t:1"],
        ),
        (
            format!("(induce {{:when #{{{read} {listed}}} :assert #{{(?t :out/v* :seen)}}}})"),
            seen,
            &["t:1"],
        ),
        (format!("{view} {read} {listed})"), page, &["t:1"]),
        (
            format!("(rule (deduce (?t :out/v* :seen)) {read} (unless {listed}))"),
            seen,
            &["t:2", "t:3"],
        ),
        (
            format!(
                "(induce {{:when #{{{read} (unless {listed})}} \
                 :assert #{{(?t :out/v* :seen)}}}})"
            ),
            seen,
            &["t:2", "t:3"],
        ),
        (
            format!("{view} {read} (unless {listed}))"),
            page,
            &["t:2", "t:3"],
        ),
    ] {
        let mut notebook = open(&[&rule, facts]).await?;
        let held = notebook.submit(select).await?.0;
        let entities: Vec<&str> = held
            .iter()
            .filter_map(|row| row.trim_start_matches(['(', '[']).split([' ', ']']).next())
            .collect();
        assert_eq!(entities, answered, "{rule}: {held:?}");
    }
    Ok(())
}
