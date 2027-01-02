//! What a query reads is expanded by the rules about syntax, as the premises
//! of a rule are, and so is a fact asked by itself. A premise that two rules
//! expand differently means either: the query gives one answer,
//! each row of it once.
//!
//! The rules are evaluated the way `SYNTAX_EVAL` chooses.

#[path = "support/row.rs"]
mod row;

use anyhow::{Result, bail};
use dialog_notation::live::Live;
use dialog_notation::{Analyzer, Checked, Error, Segment, Severity, Step, apply, syntax_rules};
use dialog_peer::helpers::{test_repo, test_session_with_peer};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const CLAIMS: &str = r#"
(concept :todo/title :the demo.todo/title :as text)
(concept :todo/done :the demo.todo/done :as boolean)
(concept :todo/dropped :the demo.todo/dropped :as boolean)
(concept :todo/tag :the demo.todo/tag :as text)
(concept :todo/size :the demo.todo/size :as integer)
(concept :todo/exact :the demo.todo/size :as any)
(concept :todo/most :the demo.todo/most :as integer)
"#;

/// `(app/over ?t)` by two rules, done and dropped; `(app/large ?n)` by two,
/// over 4 and under 1; `(app/sized ?t ?n)` by two that read one attribute
/// through two types; and `(app/titled ?t)` by one.
const RULES: &str = r#"
(rule (deduce (?f :syntax-expansion* `(?t :todo/done true))) @name :app/done
  (?f :syntax-form `(app/over ?t)))
(rule (deduce (?f :syntax-expansion* `(?t :todo/dropped true))) @name :app/dropped
  (?f :syntax-form `(app/over ?t)))
(rule (deduce (?f :syntax-expansion* `(?n > 4))) @name :app/much
  (?f :syntax-form `(app/large ?n)))
(rule (deduce (?f :syntax-expansion* `(?n < 1))) @name :app/none
  (?f :syntax-form `(app/large ?n)))
(rule (deduce (?f :syntax-expansion* `(?t :todo/size ?n))) @name :app/whole
  (?f :syntax-form `(app/sized ?t ?n)))
(rule (deduce (?f :syntax-expansion* `(?t :todo/exact ?n))) @name :app/exact
  (?f :syntax-form `(app/sized ?t ?n)))
(rule (deduce (?f :syntax-expansion* `(?t :todo/title _))) @name :app/titled
  (?f :syntax-form `(app/titled ?t)))
"#;

/// t:1 is done, t:2 dropped, t:3 both and t:4 neither.
const FACTS: &str = r#"
(assert (t:1 :todo/title "one")) (assert (t:2 :todo/title "two"))
(assert (t:3 :todo/title "three")) (assert (t:4 :todo/title "four"))
(assert (t:1 :todo/done true)) (assert (t:2 :todo/dropped true))
(assert (t:3 :todo/done true)) (assert (t:3 :todo/dropped true))
(assert (t:1 :todo/tag* "a")) (assert (t:1 :todo/tag* "b"))
(assert (t:2 :todo/tag* "a"))
(assert (t:1 :todo/exact 4.3)) (assert (t:2 :todo/exact 5))
"#;

/// What each form of `ask` that asks answers over the facts, sorted, beside
/// the rules, and how many warnings it has.
async fn asked(ask: &str) -> Result<(Vec<Vec<String>>, usize)> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let mut analyzer = Analyzer::new()?;
    let facts =
        syntax_rules::check_written(&analyzer, &format!("{CLAIMS}{FACTS}"), &operator).await?;
    apply(&mut analyzer, &branch, &facts, &operator).await?;
    let checked =
        syntax_rules::check_written(&analyzer, &format!("{RULES}{ask}"), &operator).await?;
    if let Some(refused) = checked.refusals().next() {
        bail!("{ask}: {}", refused.message);
    }
    let warned = checked.diagnostics().iter();
    let warned = warned.filter(|said| said.severity() == Severity::Warning);
    let warned = warned.count();
    let applied = apply(&mut analyzer, &branch, &checked, &operator).await?;
    let mut answers = Vec::new();
    for form in applied.answers.forms {
        let mut rows: Vec<String> = form.answered?.iter().map(row::value).collect();
        rows.sort();
        answers.push(rows);
    }
    Ok((answers, warned))
}

/// The refusal of `ask`, which is one, and leaves nothing to apply.
async fn refusal(ask: &str) -> Result<Error> {
    let (operator, _) = test_session_with_peer().await;
    let text = format!("{CLAIMS}{RULES}{ask}");
    let checked = syntax_rules::check_written(&Analyzer::new()?, &text, &operator).await?;
    assert!(checked.steps().is_empty(), "{ask}");
    let mut refused = checked.refusals().filter_map(|said| said.refusal.clone());
    match (refused.next(), refused.next()) {
        (Some(error), None) => Ok(error),
        other => bail!("{ask}: {other:?}"),
    }
}

const TITLES: [&str; 4] = [
    r#"(t:1 :todo/title "one")"#,
    r#"(t:2 :todo/title "two")"#,
    r#"(t:3 :todo/title "three")"#,
    r#"(t:4 :todo/title "four")"#,
];

/// The same four as a select with premises answers them.
const ROWS: [&str; 4] = [
    r#"{:t t:1 :x "one"}"#,
    r#"{:t t:2 :x "two"}"#,
    r#"{:t t:3 :x "three"}"#,
    r#"{:t t:4 :x "four"}"#,
];

/// The premise of a select, and its pattern, are expanded in place.
#[dialog_common::test]
async fn a_premise_and_a_pattern_are_expanded() -> Result<()> {
    for (ask, rows) in [
        (
            "(query (deduce (my:row :my/row* {:t ?t :x ?x})) (?t :todo/title ?x) (app/titled ?t))",
            ROWS,
        ),
        ("(app/titled ?t)", TITLES),
    ] {
        let (answers, warned) = asked(ask).await?;
        assert_eq!(answers, [rows], "{ask}");
        assert_eq!(warned, 0, "{ask}");
    }
    Ok(())
}

/// A question that a macro writes, with two expansions, is both of them: what
/// each finds is answered, as each fact of a form that stores several is stored.
#[dialog_common::test]
async fn a_question_with_two_expansions_asks_both() -> Result<()> {
    let (answers, warned) = asked("(app/over ?t)").await?;
    let answers: Vec<String> = answers.into_iter().flatten().collect();
    let expected = [
        "(t:1 :todo/done true)",
        "(t:3 :todo/done true)",
        "(t:2 :todo/dropped true)",
        "(t:3 :todo/dropped true)",
    ];
    assert_eq!(answers, expected);
    assert_eq!(warned, 1);
    Ok(())
}

/// A premise with two expansions means either. The select is one, and t:3,
/// which meets both, is one row. Under `unless` neither may hold.
#[dialog_common::test]
async fn a_premise_with_two_expansions_means_either() -> Result<()> {
    for (ask, rows) in [
        (
            "(query (deduce (my:row :my/row* {:t ?t :x ?x})) (?t :todo/title ?x) (app/over ?t))",
            &ROWS[..3],
        ),
        (
            "(query (deduce (my:row :my/row* {:t ?t :x ?x})) (?t :todo/title _) (?t :todo/title ?x) (app/over ?t))",
            &ROWS[..3],
        ),
        (
            "(query (deduce (my:row :my/row* {:t ?t :x ?x})) (?t :todo/title ?x) (unless (app/over ?t)))",
            &ROWS[3..],
        ),
        (
            "(query (deduce (my:row :my/row* {:t t:3 :x ?x})) (t:3 :todo/title ?x) (app/over t:3))",
            &ROWS[2..3],
        ),
        (
            r#"(query (deduce (my:row :my/row* {:t ?t :x "two"})) (?t :todo/title "two") (app/over ?t))"#,
            &ROWS[1..2],
        ),
        // Dialog's own count, over its relation alone.
        (
            "(query (deduce (my:row :my/row* {:t ?t :x ?x})) (?t :todo/title ?x) (?t :todo/tag* ?each) (?n = (count ?each)) (?n > 1) (app/over ?t))",
            &ROWS[..1],
        ),
    ] {
        let (answers, warned) = asked(ask).await?;
        assert_eq!(answers, [rows], "{ask}");
        assert_eq!(warned, 1, "{ask}");
    }
    let (answers, warned) =
        asked("(query (deduce (my:row :my/row* {:t ?t :x ?x})) (?t :todo/title ?x) (app/over ?t) (?t :todo/size ?n) (app/large ?n))")
            .await?;
    assert_eq!(answers, [&ROWS[1..2]]);
    assert_eq!(warned, 2);
    Ok(())
}

/// Two expansions that read one attribute, one through `integer` and one
/// through `any`. A read of `any` gives a stored 4.3 as it is, which is not
/// the 4 `integer` reads there, so a pattern meets the expansion of its own
/// type alone; the 5 meets both, and is one row.
#[dialog_common::test]
async fn each_expansion_reads_through_its_own_type() -> Result<()> {
    for (ask, rows) in [
        (
            "(query (deduce (my:row :my/row* {:t ?t :n ?n})) (?t :todo/exact ?n) (app/sized ?t ?n))",
            ["{:t t:1 :n 4.3}", "{:t t:2 :n 5}"],
        ),
        (
            "(query (deduce (my:row :my/row* {:t ?t :n ?n})) (?t :todo/size ?n) (app/sized ?t ?n))",
            ["{:t t:1 :n 4}", "{:t t:2 :n 5}"],
        ),
    ] {
        assert_eq!(asked(ask).await?.0, [rows], "{ask}");
    }
    Ok(())
}

/// A pattern of several relations, and one that counts its own.
#[dialog_common::test]
async fn the_rows_of_a_wider_pattern_are_given_once() -> Result<()> {
    for (ask, rows) in [
        (
            "(query (deduce (my:row :my/row* {:t ?t :x ?x :n ?n})) (?t :todo/title ?x :todo/size ?n) (app/over ?t))",
            [r#"{:t t:1 :x "one" :n 4}"#, r#"{:t t:2 :x "two" :n 5}"#].as_slice(),
        ),
        (
            "(query (deduce (my:row :my/row* {:t ?t :g ?g})) (?t :todo/tag* ?g) (app/over ?t))",
            &[
                r#"{:t t:1 :g "a"}"#,
                r#"{:t t:1 :g "b"}"#,
                r#"{:t t:2 :g "a"}"#,
            ],
        ),
        (
            "(query (deduce (my:row :my/row* {:t ?t :n ?n})) (?t :todo/title _) (?t :todo/tag* ?g) (?n = (count ?g)) (?n < 9) (app/over ?t))",
            &["{:t t:1 :n 2}", "{:t t:2 :n 1}", "{:t t:3 :n 0}"],
        ),
    ] {
        assert_eq!(asked(ask).await?.0, [rows], "{ask}");
    }
    Ok(())
}

/// One expansion of a select is a select an author may write too, before it
/// or after it, and the whole may be written again. Each answers its own.
#[dialog_common::test]
async fn a_select_beside_one_of_its_expansions_answers_its_own() -> Result<()> {
    let either =
        "(query (deduce (my:row :my/row* {:t ?t :x ?x})) (?t :todo/title ?x) (app/over ?t))";
    let done =
        "(query (deduce (my:row :my/row* {:t ?t :x ?x})) (?t :todo/title ?x) (?t :todo/done true))";
    let over = ROWS[..3].to_vec();
    let only = vec![ROWS[0], ROWS[2]];
    let distinct = |answers: Vec<Vec<String>>| {
        let mut seen = Vec::new();
        for rows in answers {
            if !seen.contains(&rows) {
                seen.push(rows);
            }
        }
        seen
    };
    for (ask, rows) in [
        (format!("{done} {either}"), [&only, &over]),
        (format!("{either} {done}"), [&over, &only]),
        (format!("{either} {done} {done} {either}"), [&over, &only]),
        (format!("{done} {either} {done} {either}"), [&only, &over]),
    ] {
        let answers = distinct(asked(&ask).await?.0);
        assert_eq!(answers, rows.map(Clone::clone), "{ask}");
    }
    Ok(())
}

/// Refused with both rules: several expansions of the pattern, of a part of
/// it, and of a premise whose rows the pattern gathers, since each would
/// gather its own; and more of them together than a form may come to.
#[dialog_common::test]
async fn a_pattern_takes_one_form() -> Result<()> {
    let many: String = (0..7).map(|at| format!(" (app/over ?t{at})")).collect();
    let many = format!("(query (deduce (my:row :my/row* [?t0 ?x])) (?t0 :todo/title ?x){many})");
    for (ask, why) in [
        (
            "(?t :todo/title (app/over ?t))",
            "it is what the select answers",
        ),
        (
            "(query (deduce (my:row :my/row* {:t ?t :most (max ?n)})) (?t :todo/size ?n) (app/over ?t))",
            "gathers its rows in its head",
        ),
        (
            "(query (deduce (my:row :my/row* {:t ?t :x ?x})) (?t :todo/title ?x) (?t :todo/size (app/over ?t)))",
            "no premise of a select",
        ),
        (many.as_str(), "past the limit of 64 rules"),
    ] {
        let error = refusal(ask).await?;
        assert!(
            matches!(&error, Error::Several(form, rules, because)
                if form.starts_with("(app/over") && rules.len() == 2 && because.contains(why)),
            "{ask}: {error:?}"
        );
    }
    Ok(())
}

/// A select that asks a formula of the notation's own has no rule to derive
/// its rows by, so its premise means one form: refused where it is written.
#[dialog_common::test]
async fn a_select_that_no_rule_answers_takes_one_expansion() -> Result<()> {
    let ask = "(query (deduce (my:row :my/row* [?t ?s])) (?t :todo/title ?s) ({:text ?s} syntax-read {:at ?n :tree ?tree})";
    let error = refusal(&format!("{ask} (app/over ?t))")).await?;
    assert!(
        matches!(&error, Error::Unsupported(why) if why.contains("syntax-read")),
        "{error:?}"
    );
    // With one expansion it compiles to its one query.
    let (operator, _) = test_session_with_peer().await;
    let text = format!("{CLAIMS}{RULES}{ask} (app/titled ?t))");
    let checked = syntax_rules::check_written(&Analyzer::new()?, &text, &operator).await?;
    assert!(
        checked.refusals().next().is_none(),
        "{:?}",
        checked.diagnostics()
    );
    let queries = checked.steps().iter();
    let queries = queries.filter(|step| matches!(step, Step::Query(_)));
    assert_eq!(queries.count(), 1);
    Ok(())
}

/// By rules a branch stores: the select is kept current as its facts change
/// by either expansion, beside a select of one of the expansions alone, whose
/// rows stay its own.
#[dialog_common::test]
async fn a_select_by_stored_rules_is_kept_current() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let mut analyzer = Analyzer::new()?;
    for text in [format!("{CLAIMS}{RULES}"), FACTS.to_string()] {
        let checked = syntax_rules::check(&analyzer, &branch, &text, &operator).await?;
        apply(&mut analyzer, &branch, &checked, &operator).await?;
    }
    let query = |checked: &Checked| match checked.steps() {
        [Step::Query(query)] => Ok((**query).clone()),
        steps => bail!("one query: {steps:?}"),
    };
    let live = Live::new(branch.clone());
    let mut kept = Vec::new();
    for ask in [
        "(query (deduce (my:row :my/row* {:t ?t :x ?x})) (?t :todo/title ?x) (app/over ?t))",
        "(query (deduce (my:row :my/row* {:t ?t :x ?x})) (?t :todo/title ?x) (?t :todo/done true))",
    ] {
        let checked = syntax_rules::check(&analyzer, &branch, ask, &operator).await?;
        kept.push(live.standing(query(&checked)?)?);
    }
    let sorted = |rows: Vec<_>| {
        let mut rows: Vec<String> = rows.iter().map(row::value).collect();
        rows.sort();
        rows
    };
    let first = kept[0].poll(&operator).await?.unwrap_or_default();
    assert_eq!(sorted(first), &ROWS[..3]);
    let first = kept[1].poll(&operator).await?.unwrap_or_default();
    assert_eq!(sorted(first), [ROWS[0], ROWS[2]]);

    let more = "(assert (t:4 :todo/dropped true)) (retract (t:3 :todo/done true))";
    let more = syntax_rules::check(&analyzer, &branch, more, &operator).await?;
    apply(&mut analyzer, &branch, &more, &operator).await?;
    let mut all = ROWS.map(String::from).to_vec();
    all.sort();
    let Some(moved) = kept[0].poll(&operator).await? else {
        bail!("the select did not move");
    };
    assert_eq!(sorted(moved), all);
    let Some(moved) = kept[1].poll(&operator).await? else {
        bail!("the other select did not move");
    };
    assert_eq!(sorted(moved), &ROWS[..1]);
    Ok(())
}

/// Checked form by form, a form refused for what its premise means either way
/// leaves the others as they are, with all that uses what it defines refused
/// too. A select beside them is still one query.
#[dialog_common::test]
async fn a_refusal_of_one_form_leaves_the_others() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let over = "(query (deduce (my:row :my/row* {:t ?t :x ?x})) (?t :todo/title ?x) (app/over ?t))";
    let mut analyzer = Analyzer::new()?;
    let facts = format!("{CLAIMS}{FACTS}");
    let facts = syntax_rules::check(&analyzer, &branch, &facts, &operator).await?;
    apply(&mut analyzer, &branch, &facts, &operator).await?;
    // Two values for a relation of one, and a read of that relation, which
    // its claim still declares.
    let card = "(concept :todo/card :the demo.todo/card :as {:n any})";
    let two = "(rule (deduce (?t :todo/card {:n ?n})) (?t :todo/title _) (app/sized ?t ?n))";
    let uses = "(?t :todo/card ?c)";
    let read = "(query (deduce (my:row :my/row* {:t ?t :s ?s})) (?t :todo/title ?s) ({:text ?s} syntax-read {:at ?n :tree ?tree}) \
                (app/over ?t))";
    let text = format!("{RULES}{card}{over}{two}{uses}{read}{over}");
    let checked = syntax_rules::check_forms(&analyzer, &branch, &text, &operator).await?;
    let refused: Vec<&Error> = checked
        .refusals()
        .filter_map(|said| said.refusal.as_ref())
        .collect();
    assert!(
        matches!(
            refused.as_slice(),
            [Error::Shape(_), Error::Unsupported(why)] if why.contains("syntax-read")
        ),
        "{refused:?}"
    );
    // The last select repeats the first, so there are two queries.
    let mut queries = checked.steps().iter().filter_map(|step| match step {
        Step::Query(query) => Some(&**query),
        _ => None,
    });
    let (Some(query), Some(_), None) = (queries.next(), queries.next(), queries.next()) else {
        bail!("two queries: {:?}", checked.steps());
    };
    let mut kept = Live::new(branch.clone()).standing(query)?;
    let answered = kept.poll(&operator).await?.unwrap_or_default();
    let mut rows: Vec<String> = answered.iter().map(row::value).collect();
    rows.sort();
    let mut titles = ROWS[..3].to_vec();
    titles.sort();
    assert_eq!(rows, titles);
    Ok(())
}

/// A form that expands to one fact of several relations answers in a select
/// as the fact does: held, reported, under `unless`, and as one of two
/// expansions.
#[dialog_common::test]
async fn one_fact_of_several_relations_is_read_whole() -> Result<()> {
    let rules = "(rule (deduce (?f :syntax-expansion* `(?t :todo/done true :todo/dropped true)))
                   (?f :syntax-form `(app/both ?t)))
                 (rule (deduce (?f :syntax-expansion* `(?t :todo/title ?x :todo/done true)))
                   (?f :syntax-form `(app/listed ?t ?x)))
                 (rule (deduce (?f :syntax-expansion* `(?t :todo/done true :todo/dropped true)))
                   (?f :syntax-form `(app/either ?t)))
                 (rule (deduce (?f :syntax-expansion* `(?t :todo/exact 5)))
                   (?f :syntax-form `(app/either ?t)))";
    for (form, fact) in [
        (
            "(query (deduce (my:row :my/row* {:t ?t :x ?x})) (?t :todo/title ?x) (app/both ?t))",
            "(query (deduce (my:row :my/row* {:t ?t :x ?x})) (?t :todo/title ?x) (?t :todo/done true :todo/dropped true))",
        ),
        (
            "(query (deduce (my:row :my/row* {:t ?t :x ?x})) (?t :todo/title ?x) (unless (app/both ?t)))",
            "(query (deduce (my:row :my/row* {:t ?t :x ?x})) (?t :todo/title ?x) (unless (?t :todo/done true :todo/dropped true)))",
        ),
        ("(app/listed ?t ?x)", "(?t :todo/title ?x :todo/done true)"),
    ] {
        let (formed, warned) = asked(&format!("{rules}{form}")).await?;
        let (written, _) = asked(fact).await?;
        assert!(written.iter().any(|rows| !rows.is_empty()), "{fact}");
        assert_eq!(warned, 0, "{form}");
        assert_eq!(formed, written, "{form}");
    }
    let (answers, warned) = asked(&format!(
        "{rules}(query (deduce (my:row :my/row* {{:t ?t :x ?x}})) (?t :todo/title ?x) (app/either ?t))"
    ))
    .await?;
    // t:3 is done and dropped, and t:2 has the size.
    let rows = vec![ROWS[1].to_string(), ROWS[2].to_string()];
    assert_eq!(answers, [rows]);
    assert_eq!(warned, 1);
    Ok(())
}

/// A form that reads what a macro of an earlier document declares, or reads
/// by one, stands beside a refusal it is judged again for: the macro's use
/// writes neither name.
#[dialog_common::test]
async fn a_form_is_judged_again_beside_the_macros_of_an_earlier_document() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let mut analyzer = Analyzer::new()?;
    let earlier = "(concept :c/base :the xyz.c/base :as natural)
         (concept :k/told :the xyz.k/told :as natural)
         (concept :k/other :the xyz.k/other :as natural)
         (concept :c/reader :the xyz.c/reader :as natural)
         (concept :c/two :the xyz.c/two :as natural)
         (deduce {:when #{(?f :syntax-form `(app/mk ?a))}
                  :assert #{(?f :syntax-expansion* `(concept :k/made :the xyz.k/made :as natural))
                            (?f :syntax-expansion* `(rule (deduce (?t ?a ?y)) (?t :c/base ?y)))}})
         (rule (deduce (?f :syntax-expansion* `(rule (deduce (?t ?a ?y)) (?t ?b ?y) (?t :k/told ?y))))
                  (?f :syntax-form `(app/rd ?a ?b)))";
    let earlier = syntax_rules::check(&analyzer, &branch, earlier, &operator).await?;
    assert_eq!(earlier.refusals().next(), None);
    apply(&mut analyzer, &branch, &earlier, &operator).await?;
    for (declares, reader) in [
        (
            "(app/mk :k/other)",
            "(rule (deduce (?x :c/reader ?v)) (?x :c/two ?v) (?x :k/made ?v))",
        ),
        (
            "(app/mk :k/other)",
            "(query (deduce (my:row :my/row* {:x ?x :v ?v})) (?x :c/two ?v) (?x :k/made ?v))",
        ),
        (
            "(concept :k/told :the xyz.k/told :as natural)",
            "(app/rd :c/reader :c/two)",
        ),
    ] {
        let text = format!(
            "{declares}
             (rule (deduce (?x :c/two ?v)) (?x :c/nowhere ?v))
             (rule (deduce (?x :c/two ?v)) (?x :c/base ?v))
             {reader}"
        );
        let checked = syntax_rules::check_forms(&analyzer, &branch, &text, &operator).await?;
        let refused: Vec<_> = checked.refusals().collect();
        assert!(
            matches!(refused.as_slice(), [refusal]
                if refusal.path[..1] == [Segment::Item(1)]
                    && refusal.message.starts_with(":c/nowhere ")),
            "{text}: {refused:?}"
        );
    }
    Ok(())
}
