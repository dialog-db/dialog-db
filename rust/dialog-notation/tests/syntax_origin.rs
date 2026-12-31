//! Which rule about syntax concluded something of a form is a relation
//! of its own, `:syntax-origin*`, and no slot of a fact
//! (`dialog_notation::syntax_rules`).
//!
//! The driver gives, beside each conclusion, a row on the form that was
//! compiled: what was concluded and the entity of the rule that
//! concluded it, `(?form :syntax-origin* {:concluded ?expansion :rule
//! ?rule})`, and what was concluded under the relation it was concluded
//! by. Two rules that give one form two different expansions are told by
//! those rows, in a warning that names both; the rows are the same whichever way the rules are
//! evaluated; and a query reads them from the store the driver holds
//! them in.

#![allow(deprecated)]

use std::collections::BTreeSet;

use anyhow::{Context, Result, bail};
use dialog_corpus::{Entity, Value};
use dialog_notation::compiler::check;
use dialog_notation::syntax_rules::{Conclusion, Eval, ORIGIN_ATTRIBUTE, Origin, Rules};
use dialog_notation::{Analyzer, Error, Syntax, read};
use dialog_peer::helpers::test_session_with_peer;
use dialog_query::query::PremiseQuery;
use dialog_query::{AttributeQuery, Cardinality, Term};
use dialog_repository::QueryLayer;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// Both ways the driver evaluates rules.
const WAYS: [Eval; 2] = [Eval::Inverted, Eval::Engine];

/// A rule: one pattern and one expansion.
const OVERDUE: &str = r#"(rule (deduce (?f :syntax-expansion* `(?t :todo/overdue true))) @name :app/overdue
  (?f :syntax-form `(app/overdue ?t)))"#;

/// The same rule with other names for its variables and another name.
const OVERDUE_RESPELLED: &str = r#"(rule (deduce (?form :syntax-expansion* `(?todo :todo/overdue true))) @name :app/behind
  (?form :syntax-form `(app/overdue ?todo)))"#;

/// Another rule for the same form: it concludes another expansion.
const LATE: &str = r#"(rule (deduce (?f :syntax-expansion* `(?t :todo/late true))) @name :app/late
  (?f :syntax-form `(app/overdue ?t)))"#;

/// Another rule for the same form that concludes the expansion
/// [`OVERDUE`] does: it leaves a shape out, so it is another rule.
const NARROWED: &str = r#"(rule (deduce (?f :syntax-expansion* `(?t :todo/overdue true))) @name :app/narrowed
  (?f :syntax-form `(app/overdue ?t))
  (unless (?f :syntax-form `(app/overdue :never))))"#;

/// A rule for another form that concludes the expansion [`OVERDUE`]
/// does.
const BEHIND: &str = r#"(rule (deduce (?f :syntax-expansion* `(?t :todo/overdue true))) @name :app/behind
  (?f :syntax-form `(app/behind ?t)))"#;

/// The tree of the one form `text` writes.
fn tree(text: &str) -> Result<Syntax> {
    let forms = read(text)?;
    let form = forms.first().context("a form")?;
    Ok(Syntax::try_from(form)?)
}

/// What tells each rule `text` writes from another, evaluated as `eval`
/// says.
fn told(text: &str, eval: Eval) -> Result<Vec<Entity>> {
    Ok(Rules::read_by(text, eval)?.told().to_vec())
}

/// The entity of each of the rules `text` writes in a document with `claims`,
/// which say what the names of their templates mean.
fn claimed(claims: &str, text: &str) -> Result<Vec<Entity>> {
    let trees = |text: &str| -> Result<Vec<Syntax>> {
        let forms = read(text)?;
        Ok(forms
            .iter()
            .map(Syntax::try_from)
            .collect::<Result<_, _>>()?)
    };
    let claims = trees(claims)?;
    let rules = trees(text)?.into_iter();
    rules
        .map(|rule| {
            let rule = dialog_notation::syntax_rules::stored(&rule, &claims)?;
            Ok(rule.entity().clone())
        })
        .collect()
}

/// The first characters of `entity` a rule is said by.
fn segment(entity: &Entity) -> Result<String> {
    let entity = entity.to_string();
    let (_, hash) = entity.rsplit_once(':').context("a rule's entity")?;
    Ok(hash.chars().take(6).collect())
}

/// The origin of what the rules `text` writes conclude in one round
/// about each of `forms`, evaluated as `eval` says.
async fn origin(text: &str, forms: &[&str], eval: Eval) -> Result<Vec<Origin>> {
    let (operator, _profile) = test_session_with_peer().await;
    let rules = Rules::read_by(text, eval)?;
    let forms: Vec<Syntax> = forms.iter().map(|form| tree(form)).collect::<Result<_>>()?;
    let asked: Vec<&Syntax> = forms.iter().collect();
    Ok(rules.origin(&asked, &operator).await?)
}

/// `rows` as they are compared: the form, the kind, what was concluded
/// and the rule, each as text.
fn shown(rows: &[Origin]) -> BTreeSet<(String, &'static str, String, String)> {
    rows.iter()
        .map(|row| {
            (
                row.form.to_string(),
                row.relation.kind(),
                row.concluded.to_string(),
                row.rule.to_string(),
            )
        })
        .collect()
}

/// The example of #1692: two rules that give one form two different
/// expansions are both compiled, and one warning at the form names both
/// rules by entity. The form's origin holds the two rows the warning is
/// told by: one form, two things concluded, each beside the rule that
/// concluded it. The order the rules are written in changes nothing.
#[dialog_common::test]
async fn two_rules_that_give_one_form_two_expansions_are_both_kept_with_a_warning() -> Result<()> {
    for (text, eval) in [
        (format!("{OVERDUE}\n{LATE}"), Eval::Inverted),
        (format!("{OVERDUE}\n{LATE}"), Eval::Engine),
        (format!("{LATE}\n{OVERDUE}"), Eval::Inverted),
        (format!("{LATE}\n{OVERDUE}"), Eval::Engine),
    ] {
        let overdue = &told(OVERDUE, eval)?[0];
        let late = &told(LATE, eval)?[0];
        assert_ne!(overdue, late, "{eval:?}");

        let (operator, _profile) = test_session_with_peer().await;
        let rules = Rules::read_by(&text, eval)?;
        let (expanded, rows) = rules
            .expand_with_origin(&[tree("(app/overdue todo:1)")?], &operator)
            .await?;
        let [Ok(expanded)] = expanded.as_slice() else {
            bail!("{eval:?}: expanded: {expanded:?}");
        };
        let made: Vec<String> = expanded.forms.iter().map(ToString::to_string).collect();
        assert_eq!(
            made,
            ["(todo:1 :todo/late true)", "(todo:1 :todo/overdue true)"],
            "{eval:?}"
        );
        let [warning] = expanded.warnings.as_slice() else {
            bail!("{eval:?}: one warning: {:?}", expanded.warnings);
        };
        let named = format!(
            "(app/overdue todo:1): the rules `app/late#{}` and `app/overdue#{}` conclude \
             different forms of it",
            segment(late)?,
            segment(overdue)?
        );
        assert!(warning.starts_with(&named), "{eval:?}: {warning}");

        assert_eq!(
            shown(&rows),
            BTreeSet::from([
                (
                    "(app/overdue todo:1)".to_string(),
                    "expansion",
                    "(todo:1 :todo/late true)".to_string(),
                    late.to_string()
                ),
                (
                    "(app/overdue todo:1)".to_string(),
                    "expansion",
                    "(todo:1 :todo/overdue true)".to_string(),
                    overdue.to_string()
                ),
            ]),
            "{eval:?}"
        );
    }
    Ok(())
}

/// Two rules that give one form the same expansion give it once, with no
/// warning, and its origin has two rows, one a rule.
#[dialog_common::test]
async fn two_rules_that_give_one_form_one_expansion_are_two_rows_and_no_warning() -> Result<()> {
    let text = format!("{OVERDUE}\n{NARROWED}");
    for eval in WAYS {
        let entities = told(&text, eval)?;
        let [overdue, narrowed] = entities.as_slice() else {
            bail!("two rules: {entities:?}");
        };
        assert_ne!(overdue, narrowed, "{eval:?}");

        let (operator, _profile) = test_session_with_peer().await;
        let rules = Rules::read_by(&text, eval)?;
        let (expanded, rows) = rules
            .expand_with_origin(&[tree("(app/overdue todo:1)")?], &operator)
            .await?;
        let [Ok(expanded)] = expanded.as_slice() else {
            bail!("{eval:?}: expanded: {expanded:?}");
        };
        let made: Vec<String> = expanded.forms.iter().map(ToString::to_string).collect();
        assert_eq!(made, ["(todo:1 :todo/overdue true)"], "{eval:?}");
        assert!(expanded.warnings.is_empty(), "{:?}", expanded.warnings);

        let row = |rule: &Entity| {
            (
                "(app/overdue todo:1)".to_string(),
                "expansion",
                "(todo:1 :todo/overdue true)".to_string(),
                rule.to_string(),
            )
        };
        assert_eq!(
            shown(&rows),
            BTreeSet::from([row(overdue), row(narrowed)]),
            "{eval:?}"
        );
    }
    Ok(())
}

/// One expansion that comes of two different forms, each by a rule of
/// its own: the origin of each form names the rule that fired for that
/// form and not the other, which is why the relation is on the form and
/// not on what was concluded.
#[dialog_common::test]
async fn one_expansion_of_two_forms_names_for_each_form_its_own_rule() -> Result<()> {
    let text = format!("{OVERDUE}\n{BEHIND}");
    for eval in WAYS {
        let entities = told(&text, eval)?;
        let [overdue, behind] = entities.as_slice() else {
            bail!("two rules: {entities:?}");
        };
        assert_ne!(overdue, behind, "{eval:?}");
        let rows = origin(
            &text,
            &["(app/overdue todo:1)", "(app/behind todo:1)"],
            eval,
        )
        .await?;
        let row = |form: &str, rule: &Entity| {
            (
                form.to_string(),
                "expansion",
                "(todo:1 :todo/overdue true)".to_string(),
                rule.to_string(),
            )
        };
        assert_eq!(
            shown(&rows),
            BTreeSet::from([
                row("(app/overdue todo:1)", overdue),
                row("(app/behind todo:1)", behind)
            ]),
            "{eval:?}"
        );
    }
    Ok(())
}

/// One rule written twice, the second time with other names for its
/// variables and under another name, is one entity, and a form it takes
/// has one row of origin.
#[dialog_common::test]
async fn one_rule_in_two_variable_namings_is_one_row() -> Result<()> {
    let text = format!("{OVERDUE}\n{OVERDUE_RESPELLED}");
    for eval in WAYS {
        let entities = told(&text, eval)?;
        let [first, second] = entities.as_slice() else {
            bail!("two spellings: {entities:?}");
        };
        assert_eq!(first, second, "{eval:?}");
        let rows = origin(&text, &["(app/overdue todo:1)"], eval).await?;
        assert_eq!(
            shown(&rows),
            BTreeSet::from([(
                "(app/overdue todo:1)".to_string(),
                "expansion",
                "(todo:1 :todo/overdue true)".to_string(),
                first.to_string()
            )]),
            "{eval:?}"
        );
    }
    Ok(())
}

/// One relation holds the origin of every kind of conclusion, and a host
/// is told of each row by which relation it was concluded: an expansion, a claim, an induction, a deduction,
/// an error and a warning each give a row beside the rule that
/// concluded it.
#[dialog_common::test]
async fn every_kind_of_conclusion_has_an_origin_that_says_its_relation() -> Result<()> {
    let text = r#"
(rule (deduce (?f :syntax-expansion* `(app/made ?x))) @name :app/expand
  (?f :syntax-form `(app/expand ?x)))
(rule (deduce (?f :syntax-concept* `(concept ?name :the ?the :as text))) @name :app/claim
  (?f :syntax-form `(app/text ?name ?the)))
(rule (deduce (?f :syntax-induction* `(induce {:when #{?when} :assert #{?then}}))) @name :app/induce
  (?f :syntax-form `(app/when ?when ?then)))
(rule (deduce (?f :syntax-deduction* `(deduce {:when #{?when} :assert #{?then}}))) @name :app/deduce
  (?f :syntax-form `(app/when ?when ?then)))
(rule (deduce (?f :syntax-error* "app/no is refused")) @name :app/no
  (?f :syntax-form `(app/no ?x)))
(rule (deduce (?f :syntax-warning* "app/old is old")) @name :app/old
  (?f :syntax-form `(app/old ?x)))
(rule (deduce (?f :syntax-expansion* `(app/made ?x))) @name :app/old-expand
  (?f :syntax-form `(app/old ?x)))
"#;
    let forms = [
        "(app/expand 1)",
        "(app/text :item/name demo.item/name)",
        "(app/when (?i :item/name ?n) (?i :item/label ?n))",
        "(app/no 1)",
        "(app/old 1)",
    ];
    let mut both = Vec::new();
    for eval in WAYS {
        let entities = told(text, eval)?;
        let names = [
            "expand",
            "concept",
            "induce",
            "deduce",
            "no",
            "old",
            "old-expand",
        ];
        let rule = |name: &str| -> Result<String> {
            let at = names
                .iter()
                .position(|other| *other == name)
                .context("a rule of the text")?;
            Ok(entities[at].to_string())
        };
        let rows = origin(text, &forms, eval).await?;
        let kinds: BTreeSet<(String, &'static str, String)> = rows
            .iter()
            .map(|row| {
                (
                    row.form.to_string(),
                    row.relation.kind(),
                    row.rule.to_string(),
                )
            })
            .collect();
        assert_eq!(
            kinds,
            BTreeSet::from([
                (forms[0].to_string(), "expansion", rule("expand")?),
                (forms[1].to_string(), "concept", rule("concept")?),
                (forms[2].to_string(), "induction", rule("induce")?),
                (forms[2].to_string(), "deduction", rule("deduce")?),
                (forms[3].to_string(), "error", rule("no")?),
                (forms[4].to_string(), "warning", rule("old")?),
                (forms[4].to_string(), "expansion", rule("old-expand")?),
            ]),
            "{eval:?}"
        );
        let said = |kind: Conclusion| -> Vec<String> {
            rows.iter()
                .filter(|row| row.relation == kind)
                .map(|row| row.concluded.to_string())
                .collect()
        };
        assert_eq!(
            said(Conclusion::Error),
            [r#""app/no is refused""#],
            "{eval:?}"
        );
        assert_eq!(
            said(Conclusion::Warning),
            [r#""app/old is old""#],
            "{eval:?}"
        );
        both.push(shown(&rows));
    }
    assert_eq!(both[0], both[1], "both ways give the same rows");
    Ok(())
}

/// The origin is read by a query: the rows of a compile, held as facts
/// under `dialog.syntax/origin` of each form's entity, answer a read of
/// that relation, a form two rules differ about is one read of it, a form
/// with two rows whose `concluded` differ, and what was concluded is read
/// by the relation it was concluded by.
#[dialog_common::test]
async fn a_query_reads_the_origin_of_a_compile() -> Result<()> {
    let text = format!("{OVERDUE}\n{LATE}\n{BEHIND}");
    let forms = [tree("(app/overdue todo:1)")?, tree("(app/behind todo:2)")?];
    let mut both = Vec::new();
    for eval in WAYS {
        let (operator, _profile) = test_session_with_peer().await;
        let rules = Rules::read_by(&text, eval)?;
        let (_, rows) = rules.expand_with_origin(&forms, &operator).await?;
        let memory = Origin::held(&rows)?;

        let relation: dialog_corpus::Relation = ORIGIN_ATTRIBUTE.parse()?;
        let read = AttributeQuery::new(
            Term::from(dialog_query::Relation::from(relation)),
            Term::<Entity>::var("form"),
            Term::var("origin"),
            Term::blank(),
            Some(Cardinality::Many),
        );
        let select = PremiseQuery::new(vec![read.into()], ["form", "origin"])?;
        let (answered, _) = QueryLayer::from(&memory)
            .select(select)
            .perform(&operator)
            .try_report()
            .await?;
        // Each form's rows, as the query gave them: what was concluded
        // and the rule.
        let mut by_form: std::collections::BTreeMap<String, BTreeSet<(String, String)>> =
            Default::default();
        for row in answered {
            let (Some(Value::Entity(form)), Some(origin)) = (row.get("form"), row.get("origin"))
            else {
                bail!("a row names its form and its origin");
            };
            let fields = dialog_notation::value::record(origin)?.context("a record")?;
            let (Some(concluded), Some(Value::Entity(rule)), 2) = (
                fields.get("concluded"),
                fields.get("rule"),
                fields.iter().count(),
            ) else {
                bail!("an origin says what was concluded and the rule: {origin:?}");
            };
            by_form
                .entry(form.to_string())
                .or_default()
                .insert((Syntax::entity_of(concluded)?.to_string(), rule.to_string()));
        }
        let entity = |form: &Syntax| -> Result<String> { Ok(form.entity()?.to_string()) };
        let told = rules.told();
        let concluded = |text: &str| -> Result<String> { entity(&tree(text)?) };
        assert_eq!(
            by_form.get(&entity(&forms[0])?),
            Some(&BTreeSet::from([
                (
                    concluded("(todo:1 :todo/overdue true)")?,
                    told[0].to_string()
                ),
                (concluded("(todo:1 :todo/late true)")?, told[1].to_string()),
            ])),
            "{eval:?}"
        );
        assert_eq!(
            by_form.get(&entity(&forms[1])?),
            Some(&BTreeSet::from([(
                concluded("(todo:2 :todo/overdue true)")?,
                told[2].to_string()
            )])),
            "{eval:?}"
        );
        // The forms two rules differ about, as one read: those with two rows whose
        // `concluded` differ.
        let differing: Vec<&String> = by_form
            .iter()
            .filter(|(_, rows)| {
                rows.iter()
                    .map(|(concluded, _)| concluded)
                    .collect::<BTreeSet<_>>()
                    .len()
                    > 1
            })
            .map(|(form, _)| form)
            .collect();
        assert_eq!(differing, [&entity(&forms[0])?], "{eval:?}");
        // By which relation: each expansion is held under the relation of
        // an expansion, and nothing under that of a claim.
        for (relation, count) in [(Conclusion::Expansion, 3), (Conclusion::Claim, 0)] {
            let the: dialog_corpus::Relation = relation.attribute().parse()?;
            let read = AttributeQuery::new(
                Term::from(dialog_query::Relation::from(the)),
                Term::<Entity>::var("form"),
                Term::var("made"),
                Term::blank(),
                Some(Cardinality::Many),
            );
            let select = PremiseQuery::new(vec![read.into()], ["form", "made"])?;
            let (answered, _) = QueryLayer::from(&memory)
                .select(select)
                .perform(&operator)
                .try_report()
                .await?;
            assert_eq!(answered.len(), count, "{eval:?}: {relation:?}");
        }
        both.push(by_form);
    }
    assert_eq!(both[0], both[1], "both ways give the same facts");
    Ok(())
}

/// The relation the origin is held under is the notation's own: an app
/// that claims a name for it can read it, and can neither write it nor
/// conclude it by a rule, so nothing but the driver says which rule
/// concluded. Nothing of a document that tries is compiled.
#[dialog_common::test]
fn an_app_cannot_write_or_conclude_the_origin() -> Result<()> {
    let claims = format!(
        "(concept :app/origin :the {ORIGIN_ATTRIBUTE} :as any)
         (concept :app/name :the demo.app/name :as text)"
    );
    for text in [
        r#"(assert (form:1 :app/origin* "mine"))"#,
        "(retract (form:1 :app/origin* _))",
        "(deduce {:when #{(?f :app/name ?n)} :assert #{(?f :app/origin* ?n)}})",
        "(induce {:when #{(?f :app/name ?n)} :assert #{(?f :app/origin* ?n)}})",
    ] {
        let mut analyzer = Analyzer::new()?;
        let checked = check(&analyzer, &format!("{claims}\n{text}"));
        analyzer.applied(&checked);
        let refusals: Vec<_> = checked.refusals().collect();
        assert!(
            matches!(
                refusals.as_slice(),
                [refusal] if matches!(
                    &refusal.refusal,
                    Some(Error::DialogOwned(said)) if said == ORIGIN_ATTRIBUTE
                )
            ),
            "{text}: {:?}",
            refusals
                .iter()
                .map(|refusal| &refusal.message)
                .collect::<Vec<_>>()
        );
    }
    // A read of it is taken.
    let analyzer = Analyzer::new()?;
    let checked = check(
        &analyzer,
        &format!("{claims}\n(select (?f :app/origin* ?origin))"),
    );
    assert!(
        checked.refusals().next().is_none(),
        "{:?}",
        checked.diagnostics()
    );
    Ok(())
}

/// A fact has no slot for the rule it came through: a primitive fact
/// that says `:by` among its keys is no fact, in a premise and in a
/// `select` alike, where the same fact without it is taken.
#[dialog_common::test]
fn a_fact_has_no_slot_for_its_rule() -> Result<()> {
    let claims = "(concept :grocery/label :the demo.grocery/label :as text)\n";
    let select = |by: &str| {
        format!("(select (_ claim-many {{:the :demo.grocery/label :of ?i :is ?n{by}}}))")
    };
    let deduce = |by: &str| {
        format!(
            r#"(deduce {{:when   #{{(_ claim-many {{:the :demo.grocery/label :of ?i :is ?n{by}}})}}
                        :assert #{{(_ claim-many {{:the :demo.grocery/label :of ?i :is "seen"}})}}}})"#
        )
    };
    for text in [select(""), deduce("")] {
        let mut analyzer = Analyzer::new()?;
        let checked = check(&analyzer, &format!("{claims}{text}"));
        analyzer.applied(&checked);
        assert!(
            checked.refusals().next().is_none(),
            "{text}: {:?}",
            checked.diagnostics()
        );
    }
    // In a rule the fact is refused by what a fact says.
    let mut analyzer = Analyzer::new()?;
    let text = deduce(" :by ?rule");
    let checked = check(&analyzer, &format!("{claims}{text}"));
    analyzer.applied(&checked);
    let refusals: Vec<_> = checked.refusals().collect();
    assert!(
        matches!(
            refusals.as_slice(),
            [refusal] if matches!(&refusal.refusal, Some(Error::Refused(why))
                if why.contains("a fact says `:the`, `:of`, `:is` and, where it is asked, \
                                 `:deduced`"))
        ),
        "{text}: {:?}",
        refusals
            .iter()
            .map(|refusal| (&refusal.refusal, &refusal.message))
            .collect::<Vec<_>>()
    );
    // A `select` of it selects nothing the notation knows.
    let mut analyzer = Analyzer::new()?;
    let text = select(" :by ?rule");
    let checked = check(&analyzer, &format!("{claims}{text}"));
    analyzer.applied(&checked);
    let refusals: Vec<_> = checked.refusals().collect();
    assert!(
        matches!(
            refusals.as_slice(),
            [refusal] if matches!(&refusal.refusal, Some(Error::Unknown(what))
                if what.contains(":by ?rule"))
        ),
        "{text}: {:?}",
        refusals
            .iter()
            .map(|refusal| (&refusal.refusal, &refusal.message))
            .collect::<Vec<_>>()
    );
    assert!(checked.steps().is_empty(), "{text}: nothing is compiled");
    Ok(())
}

/// The rule the review's forger named, and a form of another word for
/// the forger to speak of.
const OTHER: &str = "(app/other todo:1)";

/// No rule and no claim an author writes names a relation the driver
/// keeps for itself: the relation the rows of the origin come from, the
/// relations the lowered rules conclude by, and what is kept of a form.
/// Each is refused where the rules are read, by [`Error::Reserved`]
/// naming what was written, and alike whichever way the rules are
/// evaluated. These are the cases of
/// `design/macros/reviews/origin-relation-review.md`, F1: a rule that
/// concludes the driver's relation naming another rule (the refusal does
/// not depend on the name being a rule's, so any text stands for it), one
/// that names no rule, a premise that reads the relation, and a rule that
/// concludes an expansion by the driver's relation and not by
/// `:syntax-expansion*`.
#[dialog_common::test]
fn no_rule_an_author_writes_names_a_relation_of_the_drivers_own() -> Result<()> {
    let cases: [(&str, String); 8] = [
        (
            ":syntax-rule/origin*",
            format!(
                r#"{OVERDUE}
(rule (deduce (?f :syntax-rule/origin* {{:concluded "forged error" :kind "error" :rule "5ewXUf"}}))
  @name :app/forger
  (?f :syntax-form `(app/other ?t)))"#
            ),
        ),
        (
            ":syntax-rule/origin*",
            r#"(rule (deduce (?f :syntax-rule/origin* {:concluded "forged error" :kind "error" :rule "nosuchname"}))
  (?f :syntax-form `(app/other ?t)))"#
                .to_string(),
        ),
        (
            ":syntax-rule/origin*",
            r#"(rule (deduce (?f :syntax-warning* "read"))
  (?f :syntax-form `(app/other ?t))
  (?f :syntax-rule/origin* ?said))"#
                .to_string(),
        ),
        (
            ":syntax-rule/expansion*",
            "(rule (deduce (?f :syntax-rule/expansion* `(evil/form ?t)))
  (?f :syntax-form `(app/other ?t)))"
                .to_string(),
        ),
        (
            ":syntax-rule/later*",
            r#"(rule (deduce (?f :syntax-rule/later* {:concluded "forged" :kind "error" :rule "5ewXUf"}))
  (?f :syntax-form `(app/other ?t)))"#
                .to_string(),
        ),
        // Another name for the driver's relation, by a claim.
        (
            "syntax.rule/origin",
            r#"(concept :app/sneak :the syntax.rule/origin :as any)
(rule (deduce (?f :app/sneak* {:concluded "forged" :kind "error" :rule "5ewXUf"}))
  (?f :syntax-form `(app/other ?t)))"#
                .to_string(),
        ),
        // What is kept of a form that fits a pattern, and the form as
        // the engine reads it whole.
        (
            ":syntax-match/fits*",
            r#"(rule (deduce (?f :syntax-warning* "read"))
  (?f :syntax-form `(app/other ?t))
  (?f :syntax-match/fits* ?said))"#
                .to_string(),
        ),
        (
            ":syntax-form/value",
            r#"(rule (deduce (?f :syntax-warning* "read"))
  (?f :syntax-form `(app/other ?t))
  (?f :syntax-form/value ?said))"#
                .to_string(),
        ),
    ];
    for eval in WAYS {
        for (name, text) in &cases {
            let read = Rules::read_by(text, eval);
            assert!(
                matches!(&read, Err(Error::Reserved(said)) if said == name),
                "{eval:?}: {text}: {:?}",
                read.as_ref().map(|_| "read").map_err(ToString::to_string)
            );
        }
    }
    Ok(())
}

/// A text that defines rules about syntax and names a relation of the
/// driver's own is refused at the form that names it, a rule or any
/// other form, and nothing of the text is compiled: no step, no row of
/// the origin, and no definition kept.
#[dialog_common::test]
async fn a_text_that_names_a_relation_of_the_drivers_own_is_refused_at_the_form() -> Result<()> {
    let (operator, _profile) = test_session_with_peer().await;
    let forger = r#"(rule (deduce (?f :syntax-rule/origin* {:concluded "forged error" :kind "error" :rule "5ewXUf"}))
  (?f :syntax-form `(app/other ?t)))"#;
    for (text, at) in [
        (
            format!("{OVERDUE}\n{forger}\n{OTHER}\n(app/overdue todo:2)"),
            1,
        ),
        (
            format!("{OVERDUE}\n(app/overdue todo:2)\n(app/other :syntax-rule/origin*)"),
            2,
        ),
    ] {
        let mut analyzer = Analyzer::new()?;
        let checked =
            dialog_notation::syntax_rules::check_written(&analyzer, &text, &operator).await?;
        analyzer.applied(&checked);
        let refusals: Vec<_> = checked.refusals().collect();
        assert!(
            matches!(
                refusals.as_slice(),
                [refusal] if matches!(
                    &refusal.refusal,
                    Some(Error::Reserved(said)) if said == ":syntax-rule/origin*"
                ) && refusal.path.first() == Some(&dialog_notation::Segment::Item(at))
            ),
            "{text}: {:?}",
            checked.diagnostics()
        );
        assert!(checked.steps().is_empty(), "{text}: nothing is compiled");
        assert!(checked.origin().is_empty(), "{text}: no row is given");
        // The analyzer kept nothing of it: the form the rule would have
        // expanded is still one nothing says the meaning of.
        let after = check(&analyzer, "(select (?t :todo/overdue ?o))");
        analyzer.applied(&after);
        assert!(after.refusals().next().is_some(), "{text}");
    }
    Ok(())
}

/// A rule that warns of a form another rule expanded: it reads the
/// origin of the form.
const SEEN: &str = r#"(rule (deduce (?f :syntax-warning* "app/overdue is expanded by a rule")) @name :app/seen
  (?f :syntax-form `(app/overdue ?t))
  (?f :syntax-origin* {:concluded ?made :rule ?rule})
  (?f :syntax-expansion* ?made))"#;

/// A rule about syntax reads `:syntax-origin*` during the compile, with
/// no `:in`: the rows the other rules concluded about the forms of the
/// round are given beside the forms. A form a rule expanded is warned
/// of by the rule that reads its origin, a form no rule expanded is not,
/// and what the reading rule concludes has a row of its own. Both ways
/// of evaluating give the same.
#[dialog_common::test]
async fn a_rule_about_syntax_reads_the_origin_of_a_form() -> Result<()> {
    let mut both = Vec::new();
    for eval in WAYS {
        let (operator, _profile) = test_session_with_peer().await;
        let text = format!("{OVERDUE}\n{BEHIND}\n{SEEN}");
        let rules = Rules::read_by(&text, eval)?;
        let told = rules.told().to_vec();
        let forms = [tree("(app/overdue todo:1)")?, tree("(app/behind todo:2)")?];
        let (expanded, rows) = rules.expand_with_origin(&forms, &operator).await?;
        let [Ok(overdue), Ok(behind)] = expanded.as_slice() else {
            bail!("{eval:?}: expanded: {expanded:?}");
        };
        assert_eq!(
            overdue.warnings,
            ["app/overdue is expanded by a rule"],
            "{eval:?}"
        );
        assert!(
            behind.warnings.is_empty(),
            "{eval:?}: {:?}",
            behind.warnings
        );
        let made: Vec<String> = overdue.forms.iter().map(ToString::to_string).collect();
        assert_eq!(made, ["(todo:1 :todo/overdue true)"], "{eval:?}");
        assert_eq!(
            shown(&rows),
            BTreeSet::from([
                (
                    "(app/overdue todo:1)".to_string(),
                    "expansion",
                    "(todo:1 :todo/overdue true)".to_string(),
                    told[0].to_string()
                ),
                (
                    "(app/overdue todo:1)".to_string(),
                    "warning",
                    r#""app/overdue is expanded by a rule""#.to_string(),
                    told[2].to_string()
                ),
                (
                    "(app/behind todo:2)".to_string(),
                    "expansion",
                    "(todo:2 :todo/overdue true)".to_string(),
                    told[1].to_string()
                ),
            ]),
            "{eval:?}"
        );

        // With no rule that expands the form, the rule that reads its
        // origin concludes nothing of it.
        let alone = Rules::read_by(&format!("{BEHIND}\n{SEEN}"), eval)?;
        let rows = alone
            .origin(&[&tree("(app/overdue todo:1)")?], &operator)
            .await?;
        assert!(rows.is_empty(), "{eval:?}: {rows:?}");
        both.push(told);
    }
    assert_eq!(both[0], both[1], "both ways tell the rules alike");
    Ok(())
}

/// A rule reads the origin through a relation of its author's own that
/// another rule concludes from it: it is asked with the rows given, as
/// the rule that reads them is.
#[dialog_common::test]
async fn a_rule_reads_the_origin_through_a_relation_of_its_authors_own() -> Result<()> {
    let text = format!(
        r#"(concept :app/expanded-by :the demo.app/expanded-by :as entity)
{OVERDUE}
(rule (deduce (?f :app/expanded-by* ?rule)) @name :app/by
  (?f :syntax-origin* {{:concluded ?made :rule ?rule}}))
(rule (deduce (?f :syntax-warning* "a rule expands this form")) @name :app/warned
  (?f :syntax-form `(app/overdue ?t))
  (?f :app/expanded-by* ?rule))"#
    );
    for eval in WAYS {
        let (operator, _profile) = test_session_with_peer().await;
        let rules = Rules::read_by(&text, eval)?;
        let expanded = rules
            .expand(&[tree("(app/overdue todo:1)")?], &operator)
            .await?;
        let [Ok(expanded)] = expanded.as_slice() else {
            bail!("{eval:?}: expanded: {expanded:?}");
        };
        assert_eq!(expanded.warnings, ["a rule expands this form"], "{eval:?}");
    }
    Ok(())
}

/// No rule concludes the origin: a rule about syntax that concludes
/// `:syntax-origin*` is refused where the rules are read, by
/// [`Error::DialogOwned`] naming the relation, whichever way the rules
/// are evaluated.
#[dialog_common::test]
fn a_rule_about_syntax_cannot_conclude_the_origin() -> Result<()> {
    let text = r#"(rule (deduce (?f :syntax-origin* {:concluded "mine" :rule rule:mine}))
  (?f :syntax-form `(app/other ?t)))"#;
    for eval in WAYS {
        let read = Rules::read_by(text, eval);
        assert!(
            matches!(&read, Err(Error::DialogOwned(said)) if said == ORIGIN_ATTRIBUTE),
            "{eval:?}: {:?}",
            read.as_ref().map(|_| "read").map_err(ToString::to_string)
        );
    }
    Ok(())
}

/// The check of a text that defines rules and uses them hands the rows
/// of the compile on beside what the text compiles to: a row for each
/// conclusion, those of a form two rules differ about as well.
#[dialog_common::test]
async fn the_check_of_a_text_gives_the_origin_of_the_compile() -> Result<()> {
    let (operator, _profile) = test_session_with_peer().await;
    let claims = "(concept :todo/overdue :the demo.todo/overdue :as boolean)\n\
                  (concept :todo/late :the demo.todo/late :as boolean)";
    let told = claimed(claims, &format!("{OVERDUE}\n{LATE}"))?;
    let row = |concluded: &str, rule: &Entity| {
        (
            "(app/overdue todo:1)".to_string(),
            "expansion",
            concluded.to_string(),
            rule.to_string(),
        )
    };

    let text = format!("{claims}\n{OVERDUE}\n(app/overdue todo:1)");
    let mut analyzer = Analyzer::new()?;
    let checked = dialog_notation::syntax_rules::check_written(&analyzer, &text, &operator).await?;
    analyzer.applied(&checked);
    assert_eq!(
        shown(checked.origin()),
        BTreeSet::from([row("(todo:1 :todo/overdue true)", &told[0])]),
        "{:?}",
        checked.diagnostics()
    );

    // Two rules that differ, the example of #1692: both are compiled, and
    // the one warning is said at the form, where it is written.
    let both = r#"
(rule (deduce (?f :syntax-expansion* `(assert (?who :app/greeting ?text)))) @name :app/greets
  (?f :syntax-form `(app/greet ?who ?text)))
(rule (deduce (?f :syntax-expansion* `(assert (?who :app/log ?text)))) @name :app/logs
  (?f :syntax-form `(app/greet ?who ?text)))"#;
    let greet = r#"(app/greet person:ada "Hello")"#;
    let claims = "(concept :app/greeting :the demo.app/greeting :as text)\n\
                  (concept :app/log :the demo.app/log :as text)";
    let text = format!("{claims}{both}\n{greet}");
    let told = claimed(claims, both)?;
    let mut analyzer = Analyzer::new()?;
    let checked = dialog_notation::syntax_rules::check_written(&analyzer, &text, &operator).await?;
    analyzer.applied(&checked);
    let [warning] = checked.diagnostics() else {
        bail!("one warning and no refusal: {:?}", checked.diagnostics());
    };
    assert!(checked.refusals().next().is_none(), "{warning:?}");
    let span = warning.span.context("said where it is written")?;
    assert_eq!(span.text(&text), Some(greet));
    for rule in &told {
        assert!(warning.message.contains(&segment(rule)?), "{warning:?}");
    }
    assert_eq!(checked.steps().len(), 2, "both are compiled");
    let row = |concluded: &str, rule: &Entity| {
        (
            greet.to_string(),
            "expansion",
            concluded.to_string(),
            rule.to_string(),
        )
    };
    assert_eq!(
        shown(checked.origin()),
        BTreeSet::from([
            row(r#"(assert (person:ada :app/greeting "Hello"))"#, &told[0]),
            row(r#"(assert (person:ada :app/log "Hello"))"#, &told[1]),
        ])
    );

    // A text with no rule about syntax has no row.
    let mut analyzer = Analyzer::new()?;
    let checked =
        dialog_notation::syntax_rules::check_written(&analyzer, claims, &operator).await?;
    analyzer.applied(&checked);
    assert!(checked.origin().is_empty());
    Ok(())
}

/// `:concluded` holds the value as it was concluded: the text of an
/// error or a warning is a text, and a form is the value a form is kept
/// as. `:rule` is the rule's entity, and the record says nothing more. A
/// query that
/// reads the rows a host holds reads the same.
#[dialog_common::test]
async fn what_was_concluded_is_held_as_it_was_concluded() -> Result<()> {
    let text = r#"
(rule (deduce (?f :syntax-error* "app/no is refused")) @name :app/no
  (?f :syntax-form `(app/no ?x)))
(rule (deduce (?f :syntax-warning* "app/old is old")) @name :app/old
  (?f :syntax-form `(app/old ?x)))
(rule (deduce (?f :syntax-expansion* `(app/made ?x))) @name :app/old-expand
  (?f :syntax-form `(app/old ?x)))
"#;
    let mut both = Vec::new();
    for eval in WAYS {
        let rows = origin(text, &["(app/no 1)", "(app/old 1)"], eval).await?;
        let mut held = BTreeSet::new();
        for row in &rows {
            let record = row.record()?;
            let fields = dialog_notation::value::record(&record)?.context("a record")?;
            let (Some(concluded), Some(Value::Entity(rule)), 2) = (
                fields.get("concluded"),
                fields.get("rule"),
                fields.iter().count(),
            ) else {
                bail!("{eval:?}: an origin says what was concluded and the rule: {record:?}");
            };
            assert_eq!(rule, &row.rule, "{eval:?}");
            assert_eq!(concluded, &row.value()?, "{eval:?}");
            held.insert((row.relation.kind(), format!("{concluded:?}")));
        }
        assert_eq!(
            held,
            BTreeSet::from([
                (
                    "error",
                    format!("{:?}", Value::String("app/no is refused".into()))
                ),
                (
                    "warning",
                    format!("{:?}", Value::String("app/old is old".into()))
                ),
                ("expansion", format!("{:?}", tree("(app/made 1)")?.value()?)),
            ]),
            "{eval:?}"
        );
        both.push(held);
    }
    assert_eq!(both[0], both[1], "both ways hold the same");
    Ok(())
}

/// A rule reads the origin under `unless` as one premise: it warns of
/// a form the rules that do not read the origin concluded nothing of.
/// What it reads is what those rules concluded, so it is asked once they
/// have answered. Under `unless` the row is not taken apart: a negation
/// is of one premise and a record read by its fields is several, so such
/// a rule is refused where the rules are read, as the engine refuses it
/// of any relation.
#[dialog_common::test]
async fn a_rule_reads_the_origin_under_unless() -> Result<()> {
    let unseen = r#"(rule (deduce (?f :syntax-warning* "no rule says anything of this form")) @name :app/unseen
  (?f :syntax-form `(app/overdue ?t))
  (unless (?f :syntax-origin* _)))"#;
    let apart = r#"(rule (deduce (?f :syntax-warning* "no rule expands this form")) @name :app/unseen
  (?f :syntax-form `(app/overdue ?t))
  (unless (?f :syntax-origin* {:concluded _ :rule _})))"#;
    for eval in WAYS {
        let (operator, _profile) = test_session_with_peer().await;
        // With a rule that expands the form, nothing is warned.
        let rules = Rules::read_by(&format!("{OVERDUE}\n{unseen}"), eval)?;
        let rows = rules
            .origin(&[&tree("(app/overdue todo:1)")?], &operator)
            .await?;
        let kinds: Vec<&str> = rows.iter().map(|row| row.relation.kind()).collect();
        assert_eq!(kinds, ["expansion"], "{eval:?}: {rows:?}");
        // With none, the form is warned of.
        let rules = Rules::read_by(&format!("{BEHIND}\n{unseen}"), eval)?;
        let rows = rules
            .origin(&[&tree("(app/overdue todo:1)")?], &operator)
            .await?;
        let kinds: Vec<&str> = rows.iter().map(|row| row.relation.kind()).collect();
        assert_eq!(kinds, ["warning"], "{eval:?}: {rows:?}");

        let read = Rules::read_by(&format!("{OVERDUE}\n{apart}"), eval);
        assert!(
            matches!(&read, Err(Error::Refused(why)) if why.contains("a rule of its own")),
            "{eval:?}: {:?}",
            read.as_ref().map(|_| "read").map_err(ToString::to_string)
        );
    }
    Ok(())
}

/// A rule reads what other rules concluded by the relation it was
/// concluded by, under `unless` too: a rule that gives an expansion where
/// no other does is a default, and both ways of evaluating agree.
#[dialog_common::test]
async fn a_rule_reads_whether_a_form_has_an_expansion() -> Result<()> {
    let default = r#"(rule (deduce (?f :syntax-expansion* `(?t :todo/plain true))) @name :app/default
  (?f :syntax-form `(app/overdue ?t))
  (unless (?f :syntax-expansion* _)))"#;
    let errs = r#"(rule (deduce (?f :syntax-warning* "said")) @name :app/errs
  (?f :syntax-form `(app/overdue ?t)))"#;
    for eval in WAYS {
        let (operator, _profile) = test_session_with_peer().await;
        for (rules, expected) in [
            (
                format!("{default}\n{OVERDUE}"),
                "(todo:1 :todo/overdue true)",
            ),
            // A warning is no expansion.
            (format!("{default}\n{errs}"), "(todo:1 :todo/plain true)"),
        ] {
            let expanded = Rules::read_by(&rules, eval)?
                .expand(&[tree("(app/overdue todo:1)")?], &operator)
                .await?;
            let [Ok(expanded)] = expanded.as_slice() else {
                bail!("{eval:?}: expanded: {expanded:?}");
            };
            let made: Vec<String> = expanded.forms.iter().map(ToString::to_string).collect();
            assert_eq!(made, [expected], "{eval:?}");
        }
    }
    Ok(())
}

/// What the warning of two rules is of and what it is not (#1692), each
/// case with how many warnings the form has, whichever way the rules are
/// evaluated.
#[dialog_common::test]
async fn two_rules_that_differ_are_warned_of_and_nothing_else_is() -> Result<()> {
    let rule = |name: &str, relation: &str, value: &str| {
        format!(
            "(rule (deduce (?f :syntax-{relation}* {value})) @name :app/{name}
               (?f :syntax-form `(app/x ?t)))"
        )
    };
    let both = |name: &str, one: &str, other: &str| {
        format!(
            "(deduce {{:when #{{(?f :syntax-form `(app/x ?t))}}
                      :assert #{{(?f :syntax-expansion* {one}) (?f :syntax-expansion* {other})}}}} @name :app/{name})"
        )
    };
    let (one, two) = ("`(?t :a/one 1)", "`(?t :a/two 2)");
    let cases: Vec<(&str, String, usize)> = vec![
        ("one rule that gives two", both("a", one, two), 0),
        (
            "two rules that give the same two",
            format!(
                "{}\n{}",
                both("a", one, two),
                // Another rule, since it leaves a shape out.
                both("b", one, two).replace(
                    "`(app/x ?t))}",
                    "`(app/x ?t)) (unless (?f :syntax-form `(app/x :never)))}"
                )
            ),
            0,
        ),
        (
            "a rule that gives one of the two another gives",
            format!("{}\n{}", both("a", one, two), rule("b", "expansion", one)),
            1,
        ),
        (
            "three rules, each its own",
            [
                rule("a", "expansion", one),
                rule("b", "expansion", two),
                rule("c", "expansion", "`(?t :a/three 3)"),
            ]
            .join("\n"),
            3,
        ),
        (
            "a claim and a deduction",
            format!(
                "{}\n{}",
                rule("a", "concept", "`(concept :a/one :the xyz.a/one :as any)"),
                rule(
                    "b",
                    "deduction",
                    "`(rule (deduce (?t :a/two true)) (?t :a/one _))"
                )
            ),
            1,
        ),
        (
            "an expansion and an induction",
            format!(
                "{}\n{}",
                rule("a", "expansion", one),
                rule("b", "induction", "`(induce {:assert #{(?t :a/two 2)}})")
            ),
            1,
        ),
        (
            "an expansion and a warning, which is the one warning",
            format!(
                "{}\n{}",
                rule("a", "expansion", one),
                rule("b", "warning", "\"old\"")
            ),
            1,
        ),
        (
            "two warnings",
            [
                rule("a", "expansion", one),
                rule("b", "warning", "\"old\""),
                rule("c", "warning", "\"older\""),
            ]
            .join("\n"),
            2,
        ),
    ];
    for (what, text, count) in cases {
        let mut said = Vec::new();
        for eval in WAYS {
            let (operator, _profile) = test_session_with_peer().await;
            let rules = Rules::read_by(&text, eval).with_context(|| what.to_string())?;
            let expanded = rules.expand(&[tree("(app/x thing:1)")?], &operator).await?;
            let [Ok(expanded)] = expanded.as_slice() else {
                bail!("{what}: {eval:?}: expanded: {expanded:?}");
            };
            assert_eq!(
                expanded.warnings.len(),
                count,
                "{what}: {eval:?}: {:?}",
                expanded.warnings
            );
            said.push(expanded.clone());
        }
        assert_eq!(said[0], said[1], "{what}: both ways give the same");
    }
    Ok(())
}

/// The relation of an expansion with no star is refused where the rule is
/// written, saying to write the star, and a fact of it inside a backtick
/// is what the rule makes and is left alone.
#[dialog_common::test]
fn an_expansion_is_written_with_its_star() -> Result<()> {
    for eval in WAYS {
        for text in [
            "(rule (deduce (?f :syntax-expansion `(a/b ?x))) (?f :syntax-form `(a/c ?x)))",
            "(rule (deduce (?f :syntax-warning* \"w\")) (?f :syntax-form `(a/c ?x)) (unless (?f :syntax-expansion _)))",
        ] {
            let read = Rules::read_by(text, eval);
            assert!(
                matches!(&read, Err(Error::Refused(why)) if why.contains("`:syntax-expansion*`")),
                "{eval:?}: {:?}",
                read.as_ref().map(|_| "read").map_err(ToString::to_string)
            );
        }
        Rules::read_by(
            "(rule (deduce (?f :syntax-expansion* `(a/b :syntax-expansion ?x))) (?f :syntax-form `(a/c ?x)))",
            eval,
        )?;
    }
    Ok(())
}

/// A relation is the attribute its claim keeps it under. A rule that reads
/// what others concluded by a name of its author's own reads it as by the
/// notation's name, and a rule that reads what such a rule concludes by a
/// second name is asked after it all the same.
#[dialog_common::test]
async fn a_relation_is_read_by_any_name_it_is_claimed_by() -> Result<()> {
    let warns = |premise: &str| {
        format!(
            "(rule (deduce (?f :syntax-warning* \"W\")) (?f :syntax-form `(app/overdue ?t)) {premise})"
        )
    };
    let named = "(concept :app/o :the dialog.syntax/origin :as any)
(concept :app/e :the dialog.syntax/expansion :as any)
(concept :app/a :the demo.app/by :as entity)
(concept :app/b :the demo.app/by :as entity)
(rule (deduce (?f :app/a* ?r)) (?f :syntax-origin* {:concluded ?m :rule ?r}))";
    for eval in WAYS {
        let (operator, _profile) = test_session_with_peer().await;
        for (premise, warned) in [
            ("(?f :app/o* ?m)", true),
            ("(unless (?f :app/o* _))", false),
            ("(?f :app/e* ?m)", true),
            ("(unless (?f :app/e* _))", false),
            ("(?f :app/b* ?r)", true),
            ("(unless (?f :app/b* _))", false),
        ] {
            let text = format!("{named}\n{OVERDUE}\n{}", warns(premise));
            let expanded = Rules::read_by(&text, eval)?
                .expand(&[tree("(app/overdue todo:1)")?], &operator)
                .await?;
            let [Ok(expanded)] = expanded.as_slice() else {
                bail!("{eval:?} {premise}: {expanded:?}");
            };
            assert_eq!(
                expanded.warnings == ["W"],
                warned,
                "{eval:?} {premise}: {:?}",
                expanded.warnings
            );
        }
    }
    Ok(())
}

/// The check of a text finds the rules about syntax by attribute too: an
/// ordinary rule that concludes, by one name, what such a rule reads by
/// another is evaluated with them.
#[dialog_common::test]
async fn the_check_of_a_text_finds_its_rules_by_attribute() -> Result<()> {
    let (operator, _profile) = test_session_with_peer().await;
    let text = r#"(concept :todo/overdue :the demo.todo/overdue :as boolean)
(concept :app/e :the dialog.syntax/expansion :as any)
(concept :app/a :the demo.app/expanded :as any)
(concept :app/b :the demo.app/expanded :as any)
(rule (deduce (?f :syntax-expansion* `(assert (?t :todo/overdue true))))
  (?f :syntax-form `(app/overdue ?t)))
(rule (deduce (?f :app/a* ?made)) (?f :app/e* ?made))
(rule (deduce (?f :syntax-warning* "W"))
  (?f :syntax-form `(app/overdue ?t))
  (?f :app/b* ?made))
(app/overdue todo:1)"#;
    let checked =
        dialog_notation::syntax_rules::check_written(&Analyzer::new()?, text, &operator).await?;
    let said: Vec<&str> = checked
        .diagnostics()
        .iter()
        .map(|diagnostic| diagnostic.message.as_str())
        .collect();
    assert!(checked.refusals().next().is_none(), "{said:?}");
    assert!(said.contains(&"W"), "{said:?}");
    Ok(())
}

/// No rule concludes what others read its conclusions by under another
/// name either: a row given there is the driver's to say.
#[dialog_common::test]
fn a_rule_cannot_conclude_a_relation_of_syntax_by_another_name() -> Result<()> {
    for the in [ORIGIN_ATTRIBUTE, "dialog.syntax/expansion"] {
        let text = format!(
            "(concept :app/mine :the {the} :as any)
(rule (deduce (?f :app/mine* \"mine\")) (?f :syntax-form `(app/other ?t)))"
        );
        for eval in WAYS {
            let read = Rules::read_by(&text, eval);
            assert!(
                matches!(&read, Err(Error::DialogOwned(said)) if said == the),
                "{eval:?} {the}: {:?}",
                read.as_ref().map(|_| "read").map_err(ToString::to_string)
            );
        }
    }
    Ok(())
}

/// Two chains of expansions that come to one form say what is said of it
/// once, and give it once.
#[dialog_common::test]
async fn a_form_two_chains_come_to_is_warned_of_once() -> Result<()> {
    let expands = |form: &str, pattern: &str| {
        format!("(rule (deduce (?f :syntax-expansion* `{form})) (?f :syntax-form `{pattern}))\n")
    };
    let text = [
        expands("(app/p ?t)", "(app/overdue ?t)"),
        expands("(app/q ?t)", "(app/overdue ?t)"),
        expands("(app/g ?t)", "(app/p ?t)"),
        expands("(app/g ?t)", "(app/q ?t)"),
        expands("(?t :todo/overdue true)", "(app/g ?t)"),
        "(rule (deduce (?f :syntax-warning* \"G\")) (?f :syntax-form `(app/g ?t)))".to_string(),
    ]
    .concat();
    for eval in WAYS {
        let (operator, _profile) = test_session_with_peer().await;
        let expanded = Rules::read_by(&text, eval)?
            .expand(&[tree("(app/overdue todo:1)")?], &operator)
            .await?;
        let [Ok(expanded)] = expanded.as_slice() else {
            bail!("{eval:?}: {expanded:?}");
        };
        let made: Vec<String> = expanded.forms.iter().map(ToString::to_string).collect();
        assert_eq!(made, ["(todo:1 :todo/overdue true)"], "{eval:?}");
        let said = expanded.warnings.iter().filter(|said| *said == "G").count();
        assert_eq!(said, 1, "{eval:?}: {:?}", expanded.warnings);
    }
    Ok(())
}

/// Once a form was given several expansions, all it comes to is counted
/// together at every step, a step that gives each of them one form that
/// is twice as large too.
#[dialog_common::test]
async fn what_several_expansions_come_to_is_bounded_together() -> Result<()> {
    let expands = |form: &str, pattern: &str| {
        format!("(rule (deduce (?f :syntax-expansion* `{form})) (?f :syntax-form `{pattern}))\n")
    };
    // `splits` steps that give two each, then six that double one form.
    let rules = |splits: usize| {
        let mut text = String::new();
        for at in 0..splits {
            for digit in 0..2 {
                text += &expands(
                    &format!("(app/s{} [{digit} ?a])", at + 1),
                    &format!("(app/s{at} ?a)"),
                );
            }
        }
        text += &expands("(app/g0 ?a)", &format!("(app/s{splits} ?a)"));
        for at in 0..6 {
            text += &expands(
                &format!("(app/g{} [?a ?a])", at + 1),
                &format!("(app/g{at} ?a)"),
            );
        }
        text + &expands("(assert (app:x :app/v ?a))", "(app/g6 ?a)")
    };
    for eval in WAYS {
        let (operator, _profile) = test_session_with_peer().await;
        let form = [tree("(app/s0 1)")?];
        let alone = Rules::read_by(&rules(0), eval)?
            .expand(&form, &operator)
            .await?;
        assert!(
            matches!(alone.as_slice(), [Ok(made)] if made.forms.len() == 1),
            "{eval:?}: {alone:?}"
        );
        let split = Rules::read_by(&rules(4), eval)?
            .expand(&form, &operator)
            .await?;
        assert!(
            matches!(
                split.as_slice(),
                [Err(Error::Endless(endless))] if endless.past.contains("parts together")
            ),
            "{eval:?}: {split:?}"
        );
    }
    Ok(())
}

/// A text a rule says is its author's words, though it begins as a name of
/// the driver's own does: the rule is read and the form refused with it.
#[dialog_common::test]
async fn what_a_rule_says_in_words_is_no_name() -> Result<()> {
    let text = r#"(rule (deduce (?f :syntax-error* "syntax-rule/ is mine")) (?f :syntax-form `(app/no ?t)))"#;
    for eval in WAYS {
        let (operator, _profile) = test_session_with_peer().await;
        let expanded = Rules::read_by(text, eval)?
            .expand(&[tree("(app/no 1)")?], &operator)
            .await?;
        assert!(
            matches!(
                expanded.as_slice(),
                [Err(Error::Refused(why))] if why.contains("syntax-rule/ is mine")
            ),
            "{eval:?}: {expanded:?}"
        );
    }
    Ok(())
}

/// Two rules that each work alone and close a cycle through `unless`
/// together are refused where they are read, by their places among the
/// forms, and not in a round that a form of either starts. Without either
/// of them the text is read and its forms are expanded.
#[dialog_common::test]
async fn rules_that_cannot_be_evaluated_together_are_refused_where_they_are_read() -> Result<()> {
    let without = |concludes: &str, reads: &str| {
        format!(
            "(rule (deduce (?f :app/{concludes}* 1))
  (?f :syntax-form `(app/overdue ?t))
  (unless (?f :app/{reads}* _)))"
        )
    };
    let claims =
        "(concept :app/a :the demo.app/a :as any)\n(concept :app/b :the demo.app/b :as any)";
    let (mine, theirs) = (without("a", "b"), without("b", "a"));
    let reader = "(rule (deduce (?f :syntax-warning* \"A\")) (?f :app/a* _))";
    // On the cycle's relation and no part of what is wrong with it.
    let again = "(rule (deduce (?f :app/a* 2)) (?f :app/a* 1))";
    for eval in WAYS {
        let read = Rules::read_by(
            &format!("{claims}\n{mine}\n{OVERDUE}\n{reader}\n{theirs}\n{again}"),
            eval,
        );
        assert!(
            matches!(&read, Err(Error::Together(places, _, _)) if places == &[2, 5]),
            "{eval:?}: {:?}",
            read.as_ref().map(|_| "read").map_err(ToString::to_string)
        );
        let (operator, _profile) = test_session_with_peer().await;
        for one in [&mine, &theirs] {
            let expanded = Rules::read_by(&format!("{claims}\n{OVERDUE}\n{one}\n{reader}"), eval)?
                .expand(&[tree("(app/overdue todo:1)")?], &operator)
                .await?;
            assert!(matches!(expanded.as_slice(), [Ok(_)]), "{expanded:?}");
        }
    }
    Ok(())
}

/// Rules that give one relation values of two types are used together: each
/// answers. On a circle of rules a relation has one type, so there they are
/// refused where they are read, by the places of the ones that differ. A number
/// under `any` is of no type there, so beside a text it is read (#1045).
#[dialog_common::test]
fn two_rules_that_type_one_relation_apart_are_refused_only_on_a_circle() -> Result<()> {
    let text = "(concept :app/a :the demo.app/a :as any)
(concept :app/b :the demo.app/b :as any)
(rule (deduce (?f :app/a* true)) (?f :syntax-form `(app/overdue ?t)))
(rule (deduce (?f :app/a* \"one\")) (?f :syntax-form `(app/overdue ?t)))
(rule (deduce (?f :syntax-warning* \"text\")) (?f :app/a* \"one\"))";
    let circle = format!(
        "{text}
(rule (deduce (?f :app/b* ?x)) (?f :app/a* ?x))
(rule (deduce (?f :app/a* ?x)) (?f :app/b* ?x))"
    );
    for eval in WAYS {
        Rules::read_by(text, eval).with_context(|| format!("{eval:?}"))?;
        let read = Rules::read_by(&circle, eval);
        assert!(
            matches!(&read, Err(Error::Together(_, _, why)) if why.contains("different types")),
            "{eval:?}: {:?}",
            read.as_ref().map(|_| "read").map_err(ToString::to_string)
        );
        Rules::read_by(&circle.replace("true", "1"), eval).with_context(|| format!("{eval:?}"))?;
    }
    Ok(())
}

/// A rule about syntax that takes the greatest value of a relation rules
/// conclude on a circle gathers it once the circle has answered, so it is
/// read and it answers. An ordinary rule that picks one there is refused.
#[dialog_common::test]
async fn a_rule_that_gathers_what_a_circle_concludes_answers() -> Result<()> {
    let text = format!(
        "{OVERDUE}
(concept :app/a :the demo.app/a :as any)
(concept :app/b :the demo.app/b :as any)
(rule (deduce (?f :app/a* 1)) (?f :syntax-form `(app/overdue ?t)))
(rule (deduce (?f :app/a* 2)) (?f :syntax-form `(app/overdue ?t)))
(rule (deduce (?f :app/b* ?x)) (?f :app/a* ?x))
(rule (deduce (?f :app/a* ?x)) (?f :app/b* ?x))
(deduce {{:when #{{(?f :app/a* ?v-each) (?v = (max ?v-each)) (?v = 2)}} :assert #{{(?f :syntax-error* \"two\")}}}})"
    );
    for eval in WAYS {
        let (operator, _profile) = test_session_with_peer().await;
        let expanded = Rules::read_by(&text, eval)?
            .expand(&[tree("(app/overdue todo:1)")?], &operator)
            .await?;
        assert!(
            matches!(
                expanded.as_slice(),
                [Err(Error::Refused(why))] if why.contains("two")
            ),
            "{eval:?}: {expanded:?}"
        );
    }
    Ok(())
}
