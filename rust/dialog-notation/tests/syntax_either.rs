//! A premise that two rules about syntax expand differently means either of
//! the forms they make of it (#1692, decided 2026-12-25): it holds where
//! one of them does, as a concept defined twice does, and `(unless …)` of
//! it holds where neither does. Asked of facts on a branch, and not of the
//! text the expansion comes to.
//!
//! The rules are evaluated the way `SYNTAX_EVAL` chooses.

use anyhow::{Result, bail};
use dialog_notation::{Analyzer, Checked, Error, Severity, apply, syntax_rules};
use dialog_peer::helpers::{test_repo, test_session_with_peer};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// `(app/over ?t)` by two rules: a task is over where it is done, and where
/// it is dropped. `(app/hot ?t)` likewise: it is urgent, or it is late.
const RULES: &str = r#"
(concept :todo/title :the demo.todo/title :as text)
(concept :todo/done :the demo.todo/done :as boolean)
(concept :todo/dropped :the demo.todo/dropped :as boolean)
(concept :todo/urgent :the demo.todo/urgent :as boolean)
(concept :todo/late :the demo.todo/late :as boolean)
(concept :todo/tag :the demo.todo/tag :as text)
(concept :todo/found :the demo.todo/found :as any)
(concept :todo/poke :the demo.todo/poke :as {:item entity})
(concept :todo/poked :the demo.todo/poked :as text)
(concept :todo/ended :the demo.todo/ended :as {:title text})
(concept :todo/total :the demo.todo/total :as {:n any})
(concept :todo/card :the demo.todo/card :as {:v any})
(rule (deduce (?f :syntax-expansion* `(?t :todo/done true))) @name :app/done
  (?f :syntax-form `(app/over ?t)))
(rule (deduce (?f :syntax-expansion* `(?t :todo/dropped true))) @name :app/dropped
  (?f :syntax-form `(app/over ?t)))
(rule (deduce (?f :syntax-expansion* `(?t :todo/urgent true))) @name :app/urgent
  (?f :syntax-form `(app/hot ?t)))
(rule (deduce (?f :syntax-expansion* `(?t :todo/late true))) @name :app/late
  (?f :syntax-form `(app/hot ?t)))
"#;

/// t:1 is done, t:2 dropped, t:3 both and t:4 neither; t:1 is urgent, t:2
/// late, and t:3 neither.
const FACTS: &str = r#"
(assert (t:1 :todo/title "one")) (assert (t:2 :todo/title "two"))
(assert (t:3 :todo/title "three")) (assert (t:4 :todo/title "four"))
(assert (t:1 :todo/done true)) (assert (t:2 :todo/dropped true))
(assert (t:3 :todo/done true)) (assert (t:3 :todo/dropped true))
(assert (t:1 :todo/urgent true)) (assert (t:2 :todo/late true))
(assert (t:1 :todo/tag* "a")) (assert (t:1 :todo/tag* "b"))
(assert (t:2 :todo/tag* "a"))
"#;

async fn checked(text: &str) -> Result<Checked> {
    let (operator, _) = test_session_with_peer().await;
    let analyzer = Analyzer::new()?;
    Ok(syntax_rules::check_written(&analyzer, text, &operator).await?)
}

/// What `text`, beside the rules and the facts, answers to `ask`, sorted,
/// and what it is warned of.
async fn answers(text: &str, ask: &str) -> Result<(Vec<String>, Vec<String>)> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let mut analyzer = Analyzer::new()?;
    let mut warned = Vec::new();
    let mut rows = Vec::new();
    for text in [&format!("{RULES}{text}"), FACTS, ask] {
        let checked = syntax_rules::check_written(&analyzer, text, &operator).await?;
        if let Some(refused) = checked.refusals().next() {
            bail!("{text}: {}", refused.message);
        }
        let warnings = checked.diagnostics().iter();
        let warnings = warnings.filter(|said| said.severity() == Severity::Warning);
        warned.extend(warnings.map(|said| said.message.clone()));
        let applied = apply(&mut analyzer, &branch, &checked, &operator).await?;
        for form in applied.answers.forms {
            rows.extend(form.answered?.iter().map(ToString::to_string));
        }
    }
    rows.sort();
    Ok((rows, warned))
}

/// The tasks a rule finds whose premises are `premises`.
async fn found(premises: &str) -> Result<(Vec<String>, Vec<String>)> {
    let rule = format!("(rule (deduce (?t :todo/found* true)) (?t :todo/title _) {premises})");
    let (rows, warned) = answers(&rule, "(select (?t :todo/found* _))").await?;
    let tasks = rows.iter().map(|row| row[1..4].to_string()).collect();
    Ok((tasks, warned))
}

/// The refusal of `text` beside the rules, which is one.
async fn refusal(text: &str) -> Result<Error> {
    let checked = checked(&format!("{RULES}{text}")).await?;
    let mut refused = checked.refusals().filter_map(|said| said.refusal.clone());
    match (refused.next(), refused.next()) {
        (Some(error), None) => Ok(error),
        other => bail!("{text}: {other:?}"),
    }
}

/// A premise holds where either of its expansions does, a task that meets
/// both found once, and the author is told of the two rules.
#[dialog_common::test]
async fn a_premise_holds_where_either_expansion_does() -> Result<()> {
    let (tasks, warned) = found("(app/over ?t)").await?;
    assert_eq!(tasks, ["t:1", "t:2", "t:3"]);
    let [warning] = warned.as_slice() else {
        bail!("{warned:?}");
    };
    assert!(
        warning.contains("(app/over ?t)")
            && warning.contains("app/done")
            && warning.contains("app/dropped"),
        "{warning}"
    );
    Ok(())
}

/// Under `unless` neither expansion may hold: a task that meets one of the
/// two is not found.
#[dialog_common::test]
async fn unless_denies_every_expansion() -> Result<()> {
    let (tasks, warned) = found("(unless (app/over ?t))").await?;
    assert_eq!(tasks, ["t:4"]);
    assert_eq!(warned.len(), 1, "{warned:?}");
    Ok(())
}

/// Two such premises in one rule: each pair of expansions is a rule, and
/// each premise is warned of once. One held and one denied go together.
#[dialog_common::test]
async fn two_premises_that_mean_either_go_together() -> Result<()> {
    let (tasks, warned) = found("(app/over ?t) (app/hot ?t)").await?;
    assert_eq!(tasks, ["t:1", "t:2"]);
    assert_eq!(warned.len(), 2, "{warned:?}");
    let (tasks, _) = found("(app/over ?t) (unless (app/hot ?t))").await?;
    assert_eq!(tasks, ["t:3"]);
    let (tasks, _) = found("(app/hot ?t) (unless (app/over ?t))").await?;
    assert_eq!(tasks, Vec::<String>::new());
    Ok(())
}

/// Two rules approved together mean either as well, and nothing is warned.
#[dialog_common::test]
async fn an_approved_pair_means_either_with_no_warning() -> Result<()> {
    let (_, warned) = found("(app/over ?t)").await?;
    let approval = warned[0]
        .split('`')
        .find(|part| part.starts_with("(assert ("))
        .map(str::to_string);
    let Some(approval) = approval else {
        bail!("{warned:?}");
    };
    let rule = format!(
        "{approval} (rule (deduce (?t :todo/found* true)) (?t :todo/title _) (app/over ?t))"
    );
    let (rows, warned) = answers(&rule, "(select (?t :todo/found* _))").await?;
    assert_eq!(rows.len(), 3, "{rows:?}");
    assert_eq!(warned, Vec::<String>::new());
    Ok(())
}

/// The expansion of an expansion is asked about in each rule: a premise that
/// means either, inside what another came to.
#[dialog_common::test]
async fn an_expansion_goes_on_in_each_rule() -> Result<()> {
    let more = "(rule (deduce (?f :syntax-expansion* `(app/over ?t))) @name :app/busy
       (?f :syntax-form `(app/busy ?t)))
     (rule (deduce (?f :syntax-expansion* `(app/hot ?t))) @name :app/busy-hot
       (?f :syntax-form `(app/busy ?t)))
     (rule (deduce (?t :todo/found* true)) (?t :todo/title \"two\") (app/busy ?t))
     (rule (deduce (?t :todo/found* false)) (?t :todo/title _) (unless (app/busy ?t)))";
    let (rows, _) = answers(more, "(select (?t :todo/found* ?v))").await?;
    assert_eq!(
        rows,
        ["(t:2 :todo/found* true)", "(t:4 :todo/found* false)"]
    );
    Ok(())
}

/// A concept, an effect and the core form mean either as a `deduce` does.
#[dialog_common::test]
async fn every_rule_that_holds_such_a_premise_means_either() -> Result<()> {
    let (rows, _) = answers(
        "(rule (deduce (?t :todo/ended {:title ?title})) (?t :todo/title ?title) (app/over ?t))",
        "(select (?t :todo/ended {:title ?title}))",
    )
    .await?;
    assert_eq!(rows.len(), 3, "{rows:?}");
    let (rows, _) = answers(
        "(deduce {:when #{(?t :todo/title _) (app/over ?t)} :assert #{(?t :todo/found* 1)}})",
        "(select (?t :todo/found* _))",
    )
    .await?;
    assert_eq!(rows.len(), 3, "{rows:?}");
    Ok(())
}

/// An effect fires where either expansion holds, and writes once where both
/// do. What is said of it, its name, is said of the rule of each.
#[dialog_common::test]
async fn an_effect_fires_where_either_expansion_holds() -> Result<()> {
    let (rows, _) = answers(
        "(rule (_ :todo/poke! {:item ?t}) @name :demo.todo/poke-over
           (app/over ?t) (assert (?t :todo/poked* \"poked\")))",
        "(:todo/poke! {:item t:2}) (:todo/poke! {:item t:3}) (:todo/poke! {:item t:4})
         (select (?t :todo/poked* ?p))",
    )
    .await?;
    assert_eq!(
        rows,
        [
            "(t:2 :todo/poked* \"poked\")",
            "(t:3 :todo/poked* \"poked\")"
        ]
    );
    Ok(())
}

/// A premise that counts is folded over its relation by a rule of its own,
/// so it counts the same in the rule of either expansion.
#[dialog_common::test]
async fn a_premise_that_counts_stands_beside_one_that_means_either() -> Result<()> {
    let (rows, _) = answers(
        "(rule (deduce (?t :todo/found* ?n)) (?t :todo/tag* ?each) (?n = (count ?each)) (app/over ?t))",
        "(select (?t :todo/found* ?n))",
    )
    .await?;
    assert_eq!(
        rows,
        [
            "(t:1 :todo/found* 2)",
            "(t:2 :todo/found* 1)",
            "(t:3 :todo/found* 0)"
        ]
    );
    Ok(())
}

/// What is no premise stands for one form still: a value, a fact a rule
/// concludes, and an effect. So does a premise of a rule that counts in its
/// head, whose two rules would count apart; one it denies may mean either,
/// since that stays one rule.
#[dialog_common::test]
async fn what_cannot_mean_either_is_refused_with_why() -> Result<()> {
    for (form, why) in [
        (
            "(rule (deduce (?t :todo/found* (app/over ?t))) (?t :todo/title _))",
            "no premise",
        ),
        (
            "(rule (deduce (?t :todo/found* true)) (?t :todo/found* (app/over ?t)))",
            "no premise",
        ),
        (
            "(deduce {:when #{(?t :todo/title _)} :assert #{(app/over ?t)}})",
            "no premise",
        ),
        (
            "(rule (_ :todo/poke! {:item ?t}) (assert (app/over ?t)))",
            "no premise",
        ),
        (
            "(rule (deduce (_ :todo/total {:n (count ?t)})) (?t :todo/title _) (app/over ?t))",
            "gathers in what it concludes",
        ),
        (
            "(rule (deduce (_ :todo/total {:n (sum ?n)})) (?t :todo/tag* ?n) (app/over ?t))",
            "gathers in what it concludes",
        ),
        (
            "(rule (deduce (_ :todo/total {:n (count-distinct ?n)})) (?t :todo/tag* ?n) (app/over ?t))",
            "gathers in what it concludes",
        ),
    ] {
        let error = refusal(form).await?;
        let Error::Several(said, rules, because) = &error else {
            bail!("{form}: {error:?}");
        };
        assert!(said.starts_with("(app/over"), "{form}: {said}");
        assert_eq!(rules, &["`app/done`", "`app/dropped`"], "{form}");
        assert!(because.contains(why), "{form}: {because}");
    }
    let (rows, _) = answers(
        "(rule (deduce (_ :todo/total {:n (count ?t)})) (?t :todo/title _) (unless (app/over ?t)))",
        "(select (?all :todo/total {:n ?n}))",
    )
    .await?;
    assert!(rows.len() == 1 && rows[0].contains(":n 1"), "{rows:?}");
    Ok(())
}

/// The rules several such premises multiply into are bounded, and the form
/// past the bound is refused with what it is given.
#[dialog_common::test]
async fn the_rules_premises_multiply_into_are_bounded() -> Result<()> {
    let rule = |premises: usize| {
        let premises: String = (0..premises)
            .map(|at| format!(" (app/over ?t{at})"))
            .collect();
        format!("(rule (deduce (?t0 :todo/found* true)){premises})")
    };
    let most = checked(&format!("{RULES}{}", rule(5))).await?;
    assert!(most.refusals().next().is_none(), "{:?}", most.diagnostics());
    let error = refusal(&rule(7)).await?;
    assert!(
        matches!(&error, Error::Several(form, _, why)
            if form.starts_with("(app/over") && why.contains("past the limit of 64 rules")),
        "{error:?}"
    );
    Ok(())
}

/// Rules a branch stores mean either as the ones of a text do, with the same
/// warning, in a document that names neither.
#[dialog_common::test]
async fn rules_a_branch_stores_mean_either() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let claims: String = RULES
        .lines()
        .filter(|line| line.starts_with("(concept"))
        .map(|line| format!("{line}\n"))
        .collect();
    let mut analyzer = Analyzer::new()?;
    for text in [RULES, FACTS] {
        let checked = syntax_rules::check(&analyzer, &branch, text, &operator).await?;
        apply(&mut analyzer, &branch, &checked, &operator).await?;
    }
    for (premise, tasks) in [
        ("(app/over ?t)", vec!["t:1", "t:2", "t:3"]),
        ("(unless (app/over ?t))", vec!["t:4"]),
    ] {
        let mut analyzer = Analyzer::new()?;
        let text = format!(
            "{claims}(concept :todo/ended :the demo.todo/ended :as {{:title text}})
                     (rule (deduce (?t :todo/ended {{:title ?title}}))
               (?t :todo/title ?title) {premise})
             (select (?t :todo/ended {{:title ?title}}))"
        );
        let checked = syntax_rules::check(&analyzer, &branch, &text, &operator).await?;
        if let Some(refused) = checked.refusals().next() {
            bail!("{premise}: {}", refused.message);
        }
        assert_eq!(
            checked.diagnostics().len(),
            1,
            "{:?}",
            checked.diagnostics()
        );
        // Each document is on a repository of its own, with the same facts.
        let session = test_repo(&operator, &profile).await;
        let other = session.branch("main").open().perform(&operator).await?;
        let mut facts = Analyzer::new()?;
        for text in [RULES, FACTS] {
            let checked = syntax_rules::check_written(&facts, text, &operator).await?;
            apply(&mut facts, &other, &checked, &operator).await?;
        }
        let applied = apply(&mut analyzer, &other, &checked, &operator).await?;
        let mut found = Vec::new();
        for form in applied.answers.forms {
            found.extend(
                form.answered?
                    .iter()
                    .map(|row| row.to_string()[1..4].to_string()),
            );
        }
        found.sort();
        assert_eq!(found, tasks, "{premise}");
    }
    Ok(())
}

/// A rule that gives a relation of one value the values its premise binds is
/// refused where the expansions may bind two, in the words the same rule is
/// refused in over a relation of many values. One value a subject, bound
/// beside the premise, is fine, and so are many for a relation that takes
/// them, or one elected.
#[dialog_common::test]
async fn one_value_is_not_given_by_two_expansions() -> Result<()> {
    let values = r#"
(concept :todo/size :the demo.todo/size :as integer)
(concept :todo/rank :the demo.todo/rank :as integer)
(concept :todo/said :the demo.todo/said :as integer)
(concept :todo/value :the demo.todo/value :as integer)
(concept :todo/values :the demo.todo/values :as integer)
(rule (deduce (?f :syntax-expansion* `(?t :todo/size ?v))) @name :app/size
  (?f :syntax-form `(app/value ?t ?v)))
(rule (deduce (?f :syntax-expansion* `(?t :todo/rank ?v))) @name :app/rank
  (?f :syntax-form `(app/value ?t ?v)))
(rule (deduce (?f :syntax-expansion* `(?v = 1))) @name :app/one
  (?f :syntax-form `(app/constant ?v)))
(rule (deduce (?f :syntax-expansion* `(?v = 2))) @name :app/two
  (?f :syntax-form `(app/constant ?v)))
"#;
    let written = "(rule (deduce (?t :todo/value ?v)) (?t :todo/said* ?v))";
    let written = refusal(&format!("{values}{written}")).await?.to_string();
    for form in [
        "(rule (deduce (?t :todo/value ?v)) (app/value ?t ?v))",
        "(rule (deduce (?t :todo/value ?v)) (?t :todo/title _) (app/constant ?v))",
        "(rule (deduce (?t :todo/card {:v ?v})) (?t :todo/title _) (app/value ?t ?v))",
    ] {
        let error = refusal(&format!("{values}{form}")).await?;
        assert!(matches!(&error, Error::Shape(_)), "{form}: {error:?}");
        assert_eq!(error.to_string(), written, "{form}");
    }
    let facts = "(assert (t:1 :todo/size 5)) (assert (t:1 :todo/rank 7))";
    for (form, ask, rows) in [
        (
            "(rule (deduce (?t :todo/value ?v)) (?t :todo/size ?v) (app/over ?t))",
            "(select (?t :todo/value ?v))",
            ["(t:1 :todo/value 5)"].as_slice(),
        ),
        (
            "(rule (deduce (?t :todo/value ?v)) (?t :todo/size ?v) (app/value ?t ?v))",
            "(select (?t :todo/value ?v))",
            &["(t:1 :todo/value 5)"],
        ),
        (
            "(rule (deduce (?t :todo/values* ?v)) (app/value ?t ?v))",
            "(select (?t :todo/values* ?v))",
            &["(t:1 :todo/values* 5)", "(t:1 :todo/values* 7)"],
        ),
    ] {
        let (found, _) = answers(&format!("{values}{form}"), &format!("{facts}{ask}")).await?;
        assert_eq!(found, rows, "{form}");
    }
    let picked =
        "(rule (deduce (?t :todo/card {:v (max ?v)})) (?t :todo/title _) (app/value ?t ?v))";
    let error = refusal(&format!("{values}{picked}")).await?.to_string();
    assert!(
        error.contains("gathers in what it concludes"),
        "the greatest is of one rule's rows, as a count is: {error}"
    );
    Ok(())
}

/// A view is kept by one rule, so one whose premise means either is refused
/// with the way round, and not as two views of one relation. Under `unless`
/// it is one rule, and works.
#[dialog_common::test]
async fn a_view_holds_no_premise_that_means_either() -> Result<()> {
    let view = |premise: &str| {
        format!(
            "{RULES}(concept :todo/page :the demo.todo/page :as {{:html any}})
                    (rule (deduce (?t :todo/page {{:html ?h}})) (?t :todo/title ?x) {premise}
               (?h = [:p ?x]))"
        )
    };
    let (operator, _) = test_session_with_peer().await;
    let analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = syntax_rules::check_written(&analyzer, &view("(app/over ?t)"), &operator).await?;
    assert!(checked.steps().is_empty());
    let refused: Vec<_> = checked.refusals().collect();
    let [said] = refused.as_slice() else {
        bail!("{refused:?}");
    };
    assert!(
        matches!(&said.refusal, Some(Error::Several(form, rules, why))
            if form == "(app/over ?t)"
                && rules == &["`app/done`", "`app/dropped`"]
                && why.contains("hold the premise in a rule")),
        "{:?}",
        said.refusal
    );
    let denied = view("(unless (app/over ?t))");
    let checked = syntax_rules::check_written(&analyzer, &denied, &operator).await?;
    assert!(
        checked.refusals().next().is_none(),
        "{:?}",
        checked.diagnostics()
    );
    // The way round.
    let round = format!(
        "{RULES}(rule (deduce (?t :todo/ended {{:title ?x}})) (?t :todo/title ?x) (app/over ?t))
         (concept :todo/page :the demo.todo/page :as {{:html any}})
         (rule (deduce (?t :todo/page {{:html ?h}})) (?t :todo/ended {{:title ?x}}) (?h = [:p ?x]))"
    );
    let checked = syntax_rules::check_written(&analyzer, &round, &operator).await?;
    assert!(
        checked.refusals().next().is_none(),
        "{:?}",
        checked.diagnostics()
    );
    Ok(())
}
