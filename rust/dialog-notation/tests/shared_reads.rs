//! A program with no cycle answers however often its rules read the same
//! concept. A concept every link of a deep chain reads, a body reading
//! one concept many times beneath a deep chain, a link reading the one
//! before twice, and a concept merging many derived attributes each read
//! through a chain: each answers what its rules derive, never a
//! `ReadsItself`, which only a read beneath a read of the same concept
//! along the path that derives it can give.

#![allow(deprecated)]

use anyhow::Result;
use dialog_notation::{Analyzer, apply, check};
use dialog_peer::helpers::{test_repo, test_session_with_peer};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// The relation the chains start from, and a concept every link reads.
const BASE: &str = r#"
(claim (:chain/base text) :xyz.chain/base)
(assert (node:a :chain/base "one"))
(claim (:chain/tag* {:t text}) :xyz.chain/tag)
(concept (?x :chain/tag* {:t ?t}) (?x :chain/base ?t))
"#;

/// The concepts of a chain `depth` long: `c0` reads the base, each `cN`
/// reads `c(N-1)`, and every link also reads `:chain/tag*`, before the
/// link it follows when `shared_first`, after it otherwise.
fn chain(depth: usize, shared_first: bool) -> String {
    let mut text = String::new();
    for at in 0..depth {
        let previous = match at {
            0 => "(?x :chain/base ?v)".to_string(),
            _ => format!("(?x :chain/c{}* {{:v ?v}})", at - 1),
        };
        let shared = "(?x :chain/tag* {:t _})";
        let body = if shared_first {
            format!("{shared} {previous}")
        } else {
            format!("{previous} {shared}")
        };
        text.push_str(&format!("(concept (?x :chain/c{at}* {{:v ?v}}) {body})\n"));
    }
    text
}

/// Every row the select `select` answers on a fresh branch after the
/// documents `program` are applied to it, as text, sorted. A refusal, a
/// diagnostic or a failed read is an error.
async fn answers(program: &[String], select: &str) -> Result<Vec<String>> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let mut rows = Vec::new();
    for text in program.iter().map(String::as_str).chain([select]) {
        let checked = check(&mut analyzer, text);
        if let Some(refused) = checked.refusals().next() {
            anyhow::bail!("{text} was refused: {}", refused.message);
        }
        let applied = apply(&branch, &checked, &operator).await?;
        anyhow::ensure!(applied.diagnostics.is_empty(), "{:?}", applied.diagnostics);
        rows.clear();
        for form in applied.answers.forms {
            let answered = form.answered?;
            rows.extend(answered.iter().map(ToString::to_string));
        }
    }
    rows.sort();
    Ok(rows)
}

/// A concept every link of a chain reads answers at the end of the
/// chain however deep it is, read before or after the link it follows.
/// Sixty and a hundred and twenty links deep it is read sixty and a
/// hundred and twenty times along one descent, by as many different
/// links, with no cycle.
#[dialog_common::test]
async fn a_concept_every_link_of_a_deep_chain_reads_answers() -> Result<()> {
    for depth in [30usize, 60, 120] {
        for shared_first in [false, true] {
            assert_eq!(
                answers(
                    &[BASE.to_string(), chain(depth, shared_first)],
                    &format!("(select (?x :chain/c{}* {{:v ?v}}))", depth - 1),
                )
                .await?,
                [format!(
                    r#"(concept.chain node:a c{}: {{:v "one"}})"#,
                    depth - 1
                )],
                "a chain {depth} deep, the shared concept read first: {shared_first}"
            );
        }
    }
    Ok(())
}

/// A body reading one derived concept many times, a wide self-join,
/// beneath a deep chain answers.
#[dialog_common::test]
async fn a_wide_self_join_under_a_deep_chain_answers() -> Result<()> {
    for (depth, width) in [(40usize, 10usize), (60, 12)] {
        let mut text = chain(depth, false);
        let reads: Vec<String> = (0..width)
            .map(|k| format!("(?x :chain/tag* {{:t ?t{k}}})"))
            .collect();
        text.push_str(&format!(
            "(claim (:chain/wide* {{:v text}}) :xyz.chain/wide)\n(concept (?x :chain/wide* {{:v ?v}}) (?x :chain/c{}* {{:v ?v}}) {})\n",
            depth - 1,
            reads.join(" ")
        ));
        assert_eq!(
            answers(
                &[BASE.to_string(), text],
                "(select (?x :chain/wide* {:v ?v}))"
            )
            .await?,
            [r#"(xyz.chain node:a wide: {:v "one"})"#],
            "{width} reads of one concept beneath a chain {depth} deep"
        );
    }
    Ok(())
}

/// A chain whose every link reads the link before it twice answers.
#[dialog_common::test]
async fn a_chain_reading_each_link_twice_answers() -> Result<()> {
    let depth = 60;
    let mut text = String::new();
    for at in 0..depth {
        let body = match at {
            0 => "(?x :chain/base ?v)".to_string(),
            _ => format!(
                "(?x :chain/c{p}* {{:v ?v}}) (?x :chain/c{p}* {{:v ?w}})",
                p = at - 1
            ),
        };
        text.push_str(&format!("(concept (?x :chain/c{at}* {{:v ?v}}) {body})\n"));
    }
    assert_eq!(
        answers(
            &[BASE.to_string(), text],
            &format!("(select (?x :chain/c{}* {{:v ?v}}))", depth - 1),
        )
        .await?,
        [format!(
            r#"(concept.chain node:a c{}: {{:v "one"}})"#,
            depth - 1
        )]
    );
    Ok(())
}

/// A concept merging `width` derived attributes of one entity, each
/// derived from the end of a chain twenty deep, answers: the merge joins
/// its reads beneath a combinator that polls only the reads that woke it,
/// and a read handed to the driver deep in one of them wakes it.
#[dialog_common::test]
async fn a_wide_merge_of_reads_through_a_chain_answers() -> Result<()> {
    for width in [30usize, 31, 48] {
        let mut text = chain(20, false);
        let mut fields = Vec::new();
        let mut reads = Vec::new();
        for k in 0..width {
            text.push_str(&format!(
                "(claim (:chain/f{k}* text) :xyz.chain/f{k})\n(deduce (?x :chain/f{k}* ?v) (?x :chain/c19* {{:v ?v}}))\n"
            ));
            fields.push(format!(":f{k}"));
            reads.push(format!("(?x :chain/f{k}* ?v{k})"));
        }
        text.push_str(&format!(
            "(claim (:chain/big* {{{}}}) :xyz.chain/big)\n(concept (?x :chain/big* {{{}}}) {})\n",
            fields
                .iter()
                .map(|field| format!("{field} text"))
                .collect::<Vec<_>>()
                .join(" "),
            fields
                .iter()
                .enumerate()
                .map(|(k, field)| format!("{field} ?v{k}"))
                .collect::<Vec<_>>()
                .join(" "),
            reads.join(" ")
        ));
        assert_eq!(
            answers(
                &[BASE.to_string(), text],
                "(select (?x :chain/big* {:f0 ?v}))"
            )
            .await?
            .len(),
            1,
            "a merge of {width} reads"
        );
    }
    Ok(())
}
