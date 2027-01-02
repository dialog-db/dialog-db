//! Programs that once answered wrong and answer right now: a member that
//! may be missing whose type has a size (#1093), a cycle of rules installed
//! by one document (#1119), and a concept of several fields over the
//! entries a rule concludes (#1083). Each is read in the forms it was
//! reported in, its definitions in one text and in several, in every order.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_query::query::{Output as _, PremiseQuery, PremiseRow};
use dialog_query::{ConceptQuery, Premise, Value};
use serde_json::json;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// What each of `selects` answers once each of `texts` is submitted, with
/// nothing said of any of them.
async fn answers(texts: &[String], selects: &[&str]) -> Result<Vec<Vec<String>>> {
    let mut notebook = Notebook::open_with(dialog_html::policies()).await?;
    for text in texts {
        let (_, said) = notebook.submit(text).await?;
        // A second rule for a name is told of: every one of these is meant.
        let said: Vec<_> = (said.into_iter())
            .filter(|said| !said.message.contains("and both answer"))
            .collect();
        anyhow::ensure!(said.is_empty(), "{text}: {said:?}");
    }
    let mut answers = Vec::new();
    for select in selects {
        let (rows, said) = notebook.submit(select).await?;
        anyhow::ensure!(said.is_empty(), "{select}: {said:?}");
        answers.push(rows);
    }
    Ok(answers)
}

/// `items` in every order.
fn orders(items: &[&str]) -> Vec<Vec<String>> {
    if items.is_empty() {
        return vec![Vec::new()];
    }
    let mut all = Vec::new();
    for at in 0..items.len() {
        let mut rest = items.to_vec();
        let first = rest.remove(at).to_string();
        for mut order in orders(&rest) {
            order.insert(0, first.clone());
            all.push(order);
        }
    }
    all
}

/// An entity without a member that may be missing is kept, the member left
/// out, whatever the member's type: a type with a size as one without
/// (#1093). Read by a select of the concept, a rule and a view, with the
/// member stored and derived.
#[dialog_common::test]
async fn it_keeps_an_entity_without_a_member_of_a_sized_type() -> Result<()> {
    for (kind, value) in [
        ("text", "\"q\""),
        ("natural", "3"),
        ("integer", "3"),
        ("float", "1.5"),
        ("natural8", "3"),
        ("natural32", "3"),
        ("integer8", "3"),
        ("integer32", "3"),
    ] {
        let claims = format!(
            "(concept :a/t :the xyz.a/t :as text)
             (concept :a/v :the xyz.a/v :as {kind})
             (concept :s/v :the xyz.s/v :as {kind})
             (concept :r/t :the xyz.r/t :as text)
             (concept :pg/x :the xyz.pg/x :as {{:html any}})"
        );
        let titles = "(assert (z:1 :a/t \"one\")) (assert (z:2 :a/t \"two\"))";
        let stored = format!("{titles} (assert (z:1 :a/v {value}))");
        let derived = format!(
            "{titles} (assert (z:1 :s/v {value})) (rule (deduce (?p :a/v ?v)) (?p :s/v ?v))"
        );
        let readers = "(rule (deduce (?p :r/t ?t)) (?p :c/o {:t ?t}))
             (view/html (?p :pg/x [:li ?t]) (?p :c/o {:t ?t}))";
        let want = vec![
            vec![
                format!("(z:1 :c/o {{:t \"one\" :v {value}}})"),
                "(z:2 :c/o {:t \"two\"})".to_string(),
            ],
            vec![
                "(z:1 :r/t \"one\")".to_string(),
                "(z:2 :r/t \"two\")".to_string(),
            ],
            vec![
                "(z:1 :pg/x {:html [:li \"one\"]})".to_string(),
                "(z:2 :pg/x {:html [:li \"two\"]})".to_string(),
            ],
        ];
        for facts in [&stored, &derived] {
            for body in [
                "(?p :a/t ?t) (?p :a/v (option ?v))",
                "(?p :a/v (option ?v)) (?p :a/t ?t)",
            ] {
                let concept = format!(
                    "(concept :c/o :the app.c/o :as {{:t any :v (option any)}}) (rule (deduce (?p :c/o {{:t ?t :v (option ?v)}})) {body})"
                );
                let parts = [&claims, facts, &concept, readers].map(ToString::to_string);
                for texts in [parts.to_vec(), vec![parts.join("\n")]] {
                    let got = answers(
                        &texts,
                        &[
                            "(select (?p :c/o ?r))",
                            "(select (?p :r/t ?t))",
                            "(select (?p :pg/x ?h))",
                        ],
                    )
                    .await?;
                    assert_eq!(got, want, "{kind}, {body}, {facts}");
                }
            }
        }
    }
    Ok(())
}

/// Three rules on a cycle answer both relations whichever way they are
/// installed: by one document or by three, in every order (#1119). The
/// relations hold one value or many: passing the value along decides
/// nothing (#1448).
#[dialog_common::test]
async fn it_answers_a_cycle_of_rules_however_it_is_installed() -> Result<()> {
    for star in ["", "*"] {
        let claims = "(concept :a/t :the xyz.a/t :as text)
             (concept :tf/v :the xyz.tf/v :as text)
             (concept :tg/v :the xyz.tg/v :as text)"
            .to_string();
        let fact = "(assert (p:1 :a/t \"q\"))";
        let rules = [
            format!("(rule (deduce (?p :tf/v{star} ?x)) (?p :a/t ?x))"),
            format!("(rule (deduce (?p :tg/v{star} ?x)) (?p :tf/v{star} ?x))"),
            format!("(rule (deduce (?p :tf/v{star} ?x)) (?p :tg/v{star} ?x))"),
        ];
        let read = |name: &str| {
            (
                format!("(select (?p :{name}/v{star} ?y))"),
                format!("(p:1 :{name}/v{star} \"q\")"),
            )
        };
        let (first, second) = (read("tf"), read("tg"));
        for order in orders(&rules.each_ref().map(String::as_str)) {
            let mut several = vec![claims.clone()];
            several.extend(order.clone());
            several.push(fact.to_string());
            let one = vec![claims.clone(), order.join("\n"), fact.to_string()];
            let whole = vec![format!("{claims}\n{}\n{fact}", order.join("\n"))];
            for texts in [several, one, whole] {
                for [this, other] in [[&first, &second], [&second, &first]] {
                    assert_eq!(
                        answers(&texts, &[&this.0, &other.0]).await?,
                        [[this.1.clone()], [other.1.clone()]],
                        "{texts:?}"
                    );
                }
            }
        }
    }
    Ok(())
}

/// A concept of several fields that reads a keyed collection answers the
/// entries a rule concludes into it beside the stored ones, as a concept of
/// the collection alone does (#1083). An entry a rule concludes under the
/// name of its own relation is #1082.
#[dialog_common::test]
async fn it_reads_derived_entries_through_a_concept_of_several_fields() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    for text in [
        "(concept :l/meta :the xyz.l :as {text text})
         (concept :o/name :the xyz.o/name :as text)
         (concept :o/src :the xyz.o/src :as text)",
        "(assert (e:1 :o/name \"n1\" :o/src \"d1\"))
         (assert (e:2 :o/name \"n2\" :o/src \"d2\"))
         (assert (e:1 :l/meta* {\"stored\" \"s\"}))",
        "(rule (deduce (?e :l/meta* {\"made\" ?v})) (?e :o/src ?v))",
    ] {
        notebook.submit(text).await?;
    }
    let entry = json!({
        "the": { "domain": "xyz.l", "keyed": "dictionary" },
        "as": "text:",
        "cardinality": "many"
    });
    let name = json!({ "the": "xyz.o/name", "as": "text:" });
    let var = |name: &str| json!({ "?": { "name": name } });
    for (fields, want) in [
        (json!({ "entry": entry }), vec!["e:1 d1", "e:1 s", "e:2 d2"]),
        (
            json!({ "entry": entry, "name": name }),
            vec!["e:1 d1 n1", "e:1 s n1", "e:2 d2 n2"],
        ),
        (
            json!({ "entry": entry, "other": entry }),
            vec!["e:1 d1 d1", "e:1 d1 s", "e:1 s d1", "e:1 s s", "e:2 d2 d2"],
        ),
    ] {
        let mut selected = vec!["this"];
        let mut terms = json!({ "this": var("this") });
        for field in ["entry", "name", "other"] {
            if fields.get(field).is_some() {
                selected.push(field);
                terms[field] = var(field);
            }
        }
        let concept: ConceptQuery =
            serde_json::from_value(json!({ "assert": { "with": fields }, "where": terms }))?;
        let premise = Premise::Assert(concept.into());
        let query = PremiseQuery::new(vec![premise], selected.iter().copied())?;
        let rows: Vec<PremiseRow> = notebook
            .branch
            .query()
            .select(query)
            .perform(&notebook.operator)
            .try_vec()
            .await?;
        let mut got: Vec<String> = rows
            .iter()
            .map(|row| {
                selected
                    .iter()
                    .map(|name| match row.get(name) {
                        Some(Value::String(text)) => text.clone(),
                        Some(Value::Entity(entity)) => entity.to_string(),
                        other => format!("{other:?}"),
                    })
                    .collect::<Vec<_>>()
                    .join(" ")
            })
            .collect();
        got.sort();
        assert_eq!(got, want, "{fields}");
    }
    Ok(())
}
