//! What a second replica knows of a claim written in the notation (#1484).
//! It prints a report and asserts nothing.
#![cfg(all(not(target_arch = "wasm32"), feature = "integration-tests"))]
#![allow(deprecated)]

use anyhow::Result;
use dialog_notation::apply::Writer;
use dialog_notation::{Analyzer, ApplyError, Step, apply, check};
use dialog_repository::{Branch, Download};

mod support {
    pub mod s3;
}

const TITLE: &str = "(claim (:todo/title text) :app.todo/title)";
const LOUD: &str = "(claim (:todo/loud any) :app.todo/loud)";
const RULE: &str = "(deduce (?t :todo/loud ?x) (?t :todo/title ?x))";
const OWN: &str = "(deduce (?t :todo/loud ?x) (?t :todo/title (text ?x)))";
const MILK: &str = r#"(assert (todo:1 :todo/title "milk"))"#;

fn short(text: &str) -> String {
    let line = text.split_whitespace().collect::<Vec<_>>().join(" ");
    line.chars().take(260).collect()
}

/// `text` applied to `branch`: its rows, its warnings and the identities
/// of the rules it installs, or why it is refused.
async fn told<E: Writer>(
    analyzer: &mut Analyzer,
    branch: &Branch,
    operator: &E,
    text: &str,
) -> String {
    let checked = check(analyzer, text);
    let rules: Vec<String> = checked
        .steps()
        .iter()
        .filter_map(|step| match step {
            Step::Deduce(rule) => Some(rule.this().to_string()),
            _ => None,
        })
        .collect();
    match apply(branch, &checked, operator).await {
        Ok(applied) => {
            let mut rows = Vec::new();
            for form in applied.answers.forms {
                match form.answered {
                    Ok(answered) => rows.extend(answered.iter().map(ToString::to_string)),
                    Err(error) => rows.push(format!("ERROR {}", short(&error.to_string()))),
                }
                for left in form.left_out {
                    rows.push(format!("LEFT OUT {}", short(&format!("{left:?}"))));
                }
            }
            rows.sort();
            let said: Vec<String> = applied
                .diagnostics
                .iter()
                .map(|said| short(&said.message))
                .collect();
            let mut out = format!("rows {rows:?}");
            if !rules.is_empty() {
                out += &format!(" | installs {rules:?}");
            }
            if !said.is_empty() {
                out += &format!(" | warns {said:?}");
            }
            out
        }
        Err(ApplyError::Refused(refused)) => format!(
            "REFUSED {} | {}",
            short(&format!("{:?}", refused.refusal)),
            short(&refused.message)
        ),
        Err(error) => format!("ERROR {}", short(&error.to_string())),
    }
}

/// Every fact under `domain` with each of `names`, by a reader of its own.
async fn facts<E: Writer>(branch: &Branch, operator: &E, domain: &str, names: &[&str]) {
    for name in names {
        let mut reader = Analyzer::new().expect("an analyzer");
        let text = format!("(claim (:z/{name}* any) :{domain}/{name}) (select (?e :z/{name}* ?v))");
        println!(
            "$     {domain}/{name}: {}",
            short(&told(&mut reader, branch, operator, &text).await)
        );
    }
}

const RULES: [&str; 5] = ["conclusion", "derives", "reads", "quarantined", "invalid"];
const ATTRIBUTES: [&str; 6] = [
    "identifier",
    "type",
    "cardinality",
    "among",
    "description",
    "revoked",
];

/// What a reader that declares nothing but how to read answers of the
/// conclusion and of the title, whatever type is stored.
async fn neutral<E: Writer>(branch: &Branch, operator: &E) -> String {
    let mut reader = Analyzer::new().expect("an analyzer");
    let text = "(claim (:n/loud* any) :app.todo/loud) (select (?t :n/loud* ?x))";
    let loud = told(&mut reader, branch, operator, text).await;
    let text = "(claim (:n/title* any) :app.todo/title) (select (?t :n/title* ?x))";
    format!(
        "loud {loud}; title {}",
        told(&mut reader, branch, operator, text).await
    )
}

#[dialog_common::test]
async fn first_part(s3: dialog_remote_s3::helpers::S3Address) -> Result<()> {
    let (writer, here, subject) = support::s3::joined(&s3, None).await?;
    let mut ours = Analyzer::new()?;
    let document = format!("{TITLE} {LOUD} {RULE} {MILK}");
    println!("$ A evaluates {document}");
    println!("$   {}", told(&mut ours, &here, &writer, &document).await);
    println!("$ A holds");
    facts(&here, &writer, "dialog.attribute", &ATTRIBUTES).await;
    facts(&here, &writer, "dialog.rule", &RULES).await;
    here.push().perform(&writer).await?;

    let (reader, there, _) = support::s3::joined(&s3, Some(subject)).await?;
    there.pull(Download::MinimalRanges).perform(&reader).await?;
    println!("$ B pulled; each line by an analyzer that read nothing before");
    for text in [
        "(select (?t :todo/title ?x))",
        "(select (?t :app.todo/title ?x))",
        "(select (?t :todo/loud ?x))",
        "(select (?t :app.todo/loud ?x))",
        "(claim (:todo/title text) :app.todo/title) (select (?t :todo/title ?x))",
        "(claim (:todo/loud any) :app.todo/loud) (select (?t :todo/loud ?x))",
        "(claim (:todo/title natural) :app.todo/title) (select (?t :todo/title ?x))",
    ] {
        let mut theirs = Analyzer::new()?;
        println!(
            "$   {text}\n$     {}",
            told(&mut theirs, &there, &reader, text).await
        );
    }
    Ok(())
}

#[dialog_common::test]
async fn second_part(s3: dialog_remote_s3::helpers::S3Address) -> Result<()> {
    for rule in [RULE, OWN] {
        for (declared, writes) in [
            ("", ""),
            (LOUD, ""),
            (
                "(claim (:todo/title text) :app.todo/title) (claim (:todo/loud any) :app.todo/loud)",
                "",
            ),
            (
                "(claim (:todo/title any) :app.todo/title) (claim (:todo/loud any) :app.todo/loud)",
                "(assert (todo:2 :todo/title 7))",
            ),
            (
                "(claim (:todo/title natural) :app.todo/title) (claim (:todo/loud any) :app.todo/loud)",
                "(assert (todo:2 :todo/title 7))",
            ),
        ] {
            let (writer, here, subject) = support::s3::joined(&s3, None).await?;
            let mut ours = Analyzer::new()?;
            println!("$ == A: {TITLE} {LOUD} {rule} {MILK}");
            let text = format!("{TITLE} {LOUD} {rule} {MILK}");
            println!("$   A {}", told(&mut ours, &here, &writer, &text).await);
            here.push().perform(&writer).await?;
            let (reader, there, _) = support::s3::joined(&s3, Some(subject)).await?;
            there.pull(Download::MinimalRanges).perform(&reader).await?;
            let mut theirs = Analyzer::new()?;
            let text = format!("{declared} {rule} {writes}");
            println!("$   B declares {declared:?}, evaluates the rule {writes}");
            println!("$   B {}", told(&mut theirs, &there, &reader, &text).await);
            there.push().perform(&reader).await?;
            here.pull(Download::MinimalRanges).perform(&writer).await?;
            there.pull(Download::MinimalRanges).perform(&reader).await?;
            println!("$   after both synced");
            let loud = "(select (?t :todo/loud ?x))";
            println!(
                "$   A as declared: {}",
                told(&mut ours, &here, &writer, loud).await
            );
            println!(
                "$   B as declared: {}",
                told(&mut theirs, &there, &reader, loud).await
            );
            println!("$   A by any: {}", neutral(&here, &writer).await);
            println!("$   B by any: {}", neutral(&there, &reader).await);
            facts(
                &here,
                &writer,
                "dialog.rule",
                &["conclusion", "quarantined", "invalid"],
            )
            .await;
            facts(&here, &writer, "dialog.attribute", &["identifier", "type"]).await;
        }
    }
    Ok(())
}

/// That this program's reader sees an attribute the engine stored: the
/// control of the empty `dialog.attribute/*` rows above.
#[dialog_common::test]
async fn zz_control(s3: dialog_remote_s3::helpers::S3Address) -> Result<()> {
    let (writer, here, _) = support::s3::joined(&s3, None).await?;
    let title: dialog_query::AttributeDescriptor = serde_json::from_value(serde_json::json!({
        "the": "app.todo/title", "as": "Text", "cardinality": "one"
    }))?;
    here.transaction()
        .declare(&title)?
        .commit()
        .publish()
        .perform(&writer)
        .await?;
    println!("$ control: the engine's declare of app.todo/title");
    facts(&here, &writer, "dialog.attribute", &ATTRIBUTES).await;
    Ok(())
}
