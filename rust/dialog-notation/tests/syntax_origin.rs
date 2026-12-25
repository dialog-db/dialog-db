//! Which rule about syntax concluded something of a form is a relation
//! of its own, `:syntax/origin*`, and no slot of a fact
//! (`dialog_notation::syntax_rules`).
//!
//! The driver gives, beside each conclusion, a row on the form that was
//! compiled: what was concluded, by which relation, and the entity of
//! the rule that concluded it,
//! `(?form :syntax/origin* {:concluded ?expansion :rule ?rule :kind ?kind})`.
//! Two rules that give one form two different expansions are told by
//! those rows; the rows are the same whichever way the rules are
//! evaluated; and a query reads them from the store the driver holds
//! them in.

#![allow(deprecated)]

use std::collections::BTreeSet;

use anyhow::{Context, Result, bail};
use dialog_corpus::{Entity, Value};
use dialog_notation::syntax_rules::{Conclusion, Eval, ORIGIN_ATTRIBUTE, Origin, Rules};
use dialog_notation::{Analyzer, Error, Syntax, check, read};
use dialog_peer::helpers::test_session_with_peer;
use dialog_query::query::PremiseQuery;
use dialog_query::{AttributeQuery, Cardinality, Term};
use dialog_repository::QueryLayer;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// Both ways the driver evaluates rules.
const WAYS: [Eval; 2] = [Eval::Inverted, Eval::Engine];

/// A rule: one pattern and one expansion.
const OVERDUE: &str = r#"(deduce (?f :syntax/expansion `(?t :todo/overdue true)) :name :app/overdue
  (?f :syntax/form `(app/overdue ?t)))"#;

/// The same rule with other names for its variables and another name.
const OVERDUE_RESPELLED: &str = r#"(deduce (?form :syntax/expansion `(?todo :todo/overdue true)) :name :app/behind
  (?form :syntax/form `(app/overdue ?todo)))"#;

/// Another rule for the same form: it concludes another expansion.
const LATE: &str = r#"(deduce (?f :syntax/expansion `(?t :todo/late true)) :name :app/late
  (?f :syntax/form `(app/overdue ?t)))"#;

/// Another rule for the same form that concludes the expansion
/// [`OVERDUE`] does: it leaves a shape out, so it is another rule.
const NARROWED: &str = r#"(deduce (?f :syntax/expansion `(?t :todo/overdue true)) :name :app/narrowed
  (?f :syntax/form `(app/overdue ?t))
  (unless (?f :syntax/form `(app/overdue :never))))"#;

/// A rule for another form that concludes the expansion [`OVERDUE`]
/// does.
const BEHIND: &str = r#"(deduce (?f :syntax/expansion `(?t :todo/overdue true)) :name :app/behind
  (?f :syntax/form `(app/behind ?t)))"#;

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

/// The first characters of `entity` a rule is said by.
fn segment(entity: &Entity) -> Result<String> {
    let entity = entity.to_string();
    let hash = entity.strip_prefix("rule:").context("a rule's entity")?;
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
                row.kind.kind(),
                row.concluded.to_string(),
                row.rule.to_string(),
            )
        })
        .collect()
}

/// Two rules that give one form two different expansions refuse the
/// form, the refusal naming both rules by entity, and the form's origin
/// holds the two rows the refusal is told by: one form, two things
/// concluded, each beside the rule that concluded it.
#[dialog_common::test]
async fn two_rules_that_give_one_form_two_expansions_are_refused_by_its_origin() -> Result<()> {
    let text = format!("{OVERDUE}\n{LATE}");
    for eval in WAYS {
        let entities = told(&text, eval)?;
        let [overdue, late] = entities.as_slice() else {
            bail!("two rules: {entities:?}");
        };
        assert_ne!(overdue, late, "{eval:?}");

        let (operator, _profile) = test_session_with_peer().await;
        let rules = Rules::read_by(&text, eval)?;
        let (expanded, rows) = rules
            .expand_with_origin(&[tree("(app/overdue todo:1)")?], &operator)
            .await?;
        let [Err(Error::Several(form, named, why))] = expanded.as_slice() else {
            bail!("{eval:?}: refused as ambiguous: {expanded:?}");
        };
        assert_eq!(form, "(app/overdue todo:1)", "{eval:?}");
        assert!(why.contains("different expansions"), "{eval:?}: {why}");
        let mut expected = vec![
            format!("`app/late#{}`", segment(late)?),
            format!("`app/overdue#{}`", segment(overdue)?),
        ];
        expected.sort();
        assert_eq!(named, &expected, "{eval:?}");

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

/// Two rules that give one form the same expansion disagree about
/// nothing: the form is expanded, and its origin has two rows, one a
/// rule.
#[dialog_common::test]
async fn two_rules_that_give_one_form_one_expansion_are_two_rows_and_no_refusal() -> Result<()> {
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

/// One relation holds the origin of every kind of conclusion, and each
/// row says its kind: an expansion, a claim, an induction, a deduction,
/// an error and a warning each give a row beside the rule that
/// concluded it.
#[dialog_common::test]
async fn every_kind_of_conclusion_has_an_origin_that_says_its_kind() -> Result<()> {
    let text = r#"
(deduce (?f :syntax/expansion `(app/made ?x)) :name :app/expand
  (?f :syntax/form `(app/expand ?x)))
(deduce (?f :syntax/claim* `(claim (?name text) ?the)) :name :app/claim
  (?f :syntax/form `(app/text ?name ?the)))
(deduce (?f :syntax/induction* `(induce {:when #{?when} :assert #{?then}})) :name :app/induce
  (?f :syntax/form `(app/when ?when ?then)))
(deduce (?f :syntax/deduction* `(deduce {:when #{?when} :assert #{?then}})) :name :app/deduce
  (?f :syntax/form `(app/when ?when ?then)))
(deduce (?f :syntax/error* "app/no is refused") :name :app/no
  (?f :syntax/form `(app/no ?x)))
(deduce (?f :syntax/warning* "app/old is old") :name :app/old
  (?f :syntax/form `(app/old ?x)))
(deduce (?f :syntax/expansion `(app/made ?x)) :name :app/old-expand
  (?f :syntax/form `(app/old ?x)))
"#;
    let forms = [
        "(app/expand 1)",
        "(app/text :item/name :demo.item/name)",
        "(app/when (?i :item/name ?n) (?i :item/label ?n))",
        "(app/no 1)",
        "(app/old 1)",
    ];
    let mut both = Vec::new();
    for eval in WAYS {
        let entities = told(text, eval)?;
        let names = [
            "expand",
            "claim",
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
            .map(|row| (row.form.to_string(), row.kind.kind(), row.rule.to_string()))
            .collect();
        assert_eq!(
            kinds,
            BTreeSet::from([
                (forms[0].to_string(), "expansion", rule("expand")?),
                (forms[1].to_string(), "claim", rule("claim")?),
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
                .filter(|row| row.kind == kind)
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
/// that relation, and an ambiguity is one read of it, a form with two
/// rows whose `concluded` differ.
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
        let mut by_form: std::collections::BTreeMap<String, BTreeSet<(String, String, String)>> =
            Default::default();
        for row in answered {
            let (Some(Value::Entity(form)), Some(origin)) = (row.get("form"), row.get("origin"))
            else {
                bail!("a row names its form and its origin");
            };
            let fields = dialog_notation::value::record(origin)?.context("a record")?;
            let (Some(concluded), Some(Value::Entity(rule)), Some(Value::Entity(kind))) = (
                fields.get("concluded"),
                fields.get("rule"),
                fields.get("kind"),
            ) else {
                bail!("an origin says what was concluded, the rule and the kind: {origin:?}");
            };
            by_form.entry(form.to_string()).or_default().insert((
                Syntax::entity_of(concluded)?.to_string(),
                rule.to_string(),
                kind.to_string(),
            ));
        }
        let entity = |form: &Syntax| -> Result<String> { Ok(form.entity()?.to_string()) };
        let told = rules.told();
        let concluded = |text: &str| -> Result<String> { entity(&tree(text)?) };
        assert_eq!(
            by_form.get(&entity(&forms[0])?),
            Some(&BTreeSet::from([
                (
                    concluded("(todo:1 :todo/overdue true)")?,
                    told[0].to_string(),
                    "expansion:".to_string()
                ),
                (
                    concluded("(todo:1 :todo/late true)")?,
                    told[1].to_string(),
                    "expansion:".to_string()
                ),
            ])),
            "{eval:?}"
        );
        assert_eq!(
            by_form.get(&entity(&forms[1])?),
            Some(&BTreeSet::from([(
                concluded("(todo:2 :todo/overdue true)")?,
                told[2].to_string(),
                "expansion:".to_string()
            )])),
            "{eval:?}"
        );
        // The ambiguity, as one read: the forms with two rows whose
        // `concluded` differ.
        let ambiguous: Vec<&String> = by_form
            .iter()
            .filter(|(_, rows)| {
                rows.iter()
                    .map(|(concluded, _, _)| concluded)
                    .collect::<BTreeSet<_>>()
                    .len()
                    > 1
            })
            .map(|(form, _)| form)
            .collect();
        assert_eq!(ambiguous, [&entity(&forms[0])?], "{eval:?}");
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
        "(claim (:app/origin* any) :{ORIGIN_ATTRIBUTE})
         (claim (:app/name text) :demo.app/name)"
    );
    for text in [
        r#"(assert (form:1 :app/origin* "mine"))"#,
        "(retract (form:1 :app/origin* _))",
        "(deduce {:when #{(?f :app/name ?n)} :assert #{(?f :app/origin* ?n)}})",
        "(induce {:when #{(?f :app/name ?n)} :assert #{(?f :app/origin* ?n)}})",
    ] {
        let mut analyzer = Analyzer::new()?;
        let checked = check(&mut analyzer, &format!("{claims}\n{text}"));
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
    let mut analyzer = Analyzer::new()?;
    let checked = check(
        &mut analyzer,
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
    let claims = "(claim (:grocery/label* text) {:the :demo.grocery/label :cardinality :many})\n";
    let select = |by: &str| {
        format!("(select (_ claim/many {{:the :demo.grocery/label :of ?i :is ?n{by}}}))")
    };
    let deduce = |by: &str| {
        format!(
            r#"(deduce {{:when   #{{(_ claim/many {{:the :demo.grocery/label :of ?i :is ?n{by}}})}}
                        :assert #{{(_ claim/many {{:the :demo.grocery/label :of ?i :is "seen"}})}}}})"#
        )
    };
    for text in [select(""), deduce("")] {
        let mut analyzer = Analyzer::new()?;
        let checked = check(&mut analyzer, &format!("{claims}{text}"));
        assert!(
            checked.refusals().next().is_none(),
            "{text}: {:?}",
            checked.diagnostics()
        );
    }
    // In a rule the fact is refused by what a fact says.
    let mut analyzer = Analyzer::new()?;
    let text = deduce(" :by ?rule");
    let checked = check(&mut analyzer, &format!("{claims}{text}"));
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
    let checked = check(&mut analyzer, &format!("{claims}{text}"));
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
