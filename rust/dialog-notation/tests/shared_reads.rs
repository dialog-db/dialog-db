//! A program with no cycle answers however often its rules read the same
//! concept. A concept every link of a deep chain reads, a body reading
//! one concept many times beneath a deep chain, a link reading the one
//! before twice, and a concept merging many derived attributes each read
//! through a chain: each answers what its rules derive, never a
//! `ReadsItself`, which only a read beneath a read of the same concept
//! along the path that derives it can give.

#![allow(deprecated)]

use anyhow::Result;
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, apply};
use dialog_peer::helpers::{test_repo, test_session_with_peer};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// The relation the chains start from, and a concept every link reads.
const BASE: &str = r#"
(concept :chain/base :the xyz.chain/base :as text)
(assert (node:a :chain/base "one"))
(concept :chain/tag :the xyz.chain/tag :as {:t text})
(rule (deduce (?x :chain/tag* {:t ?t})) (?x :chain/base ?t))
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
        text.push_str(&format!(
            "(concept :chain/c{at} :the xyz.chain/c{at} :as {{:v any}})
                                (rule (deduce (?x :chain/c{at}* {{:v ?v}})) {body})\n"
        ));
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
        let checked = check(&analyzer, text);
        if let Some(refused) = checked.refusals().next() {
            anyhow::bail!("{text} was refused: {}", refused.message);
        }
        let applied = apply(&mut analyzer, &branch, &checked, &operator).await?;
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
                [format!(r#"(node:a :chain/c{}* {{:v "one"}})"#, depth - 1)],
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
            "(concept :chain/wide :the xyz.chain/wide :as {{:v text}})\n(rule (deduce (?x :chain/wide* {{:v ?v}})) (?x :chain/c{}* {{:v ?v}}) {})\n",
            depth - 1,
            reads.join(" ")
        ));
        assert_eq!(
            answers(
                &[BASE.to_string(), text],
                "(select (?x :chain/wide* {:v ?v}))"
            )
            .await?,
            [r#"(node:a :chain/wide* {:v "one"})"#],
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
        text.push_str(&format!(
            "(concept :chain/c{at} :the xyz.chain/c{at} :as {{:v any}})
                                (rule (deduce (?x :chain/c{at}* {{:v ?v}})) {body})\n"
        ));
    }
    assert_eq!(
        answers(
            &[BASE.to_string(), text],
            &format!("(select (?x :chain/c{}* {{:v ?v}}))", depth - 1),
        )
        .await?,
        [format!(r#"(node:a :chain/c{}* {{:v "one"}})"#, depth - 1)]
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
                "(concept :chain/f{k} :the xyz.chain/f{k} :as text)\n(rule (deduce (?x :chain/f{k}* ?v)) (?x :chain/c19* {{:v ?v}}))\n"
            ));
            fields.push(format!(":f{k}"));
            reads.push(format!("(?x :chain/f{k}* ?v{k})"));
        }
        text.push_str(&format!(
            "(concept :chain/big :the xyz.chain/big :as {{{}}})\n(rule (deduce (?x :chain/big* {{{}}})) {})\n",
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

/// The concepts of a chain `depth` long whose `c0` reads `first`, each
/// `cN` reading `c(N-1)`, with `extra` added to every link's body.
fn links(depth: usize, first: &str, extra: &str) -> String {
    let mut text = String::new();
    for at in 0..depth {
        let previous = match at {
            0 => first.to_string(),
            _ => format!("(?x :chain/c{}* {{:v ?v}})", at - 1),
        };
        text.push_str(&format!(
            "(concept :chain/c{at} :the xyz.chain/c{at} :as {{:v any}})
             (rule (deduce (?x :chain/c{at}* {{:v ?v}})) {previous} {extra})\n"
        ));
    }
    text
}

/// The one row the end of a chain `depth` long answers for `node:a`.
fn one(depth: usize, value: &str) -> Vec<String> {
    vec![format!("(node:a :chain/c{}* {{:v {value}}})", depth - 1)]
}

/// A recursive concept, sent to its fixpoint, read at the bottom of a
/// chain shallower and deeper than a read starts checking for a cycle
/// from, answers the reach the fixpoint derives.
///
/// What this pins is the rows: a fixpoint beneath reads handed to the
/// outermost one answers in full. No link reads a concept that a read
/// above it derives, so it does not tell a read feeding another its
/// input from one deriving it: it passes with that marking taken out.
/// `a_concept_every_link_of_a_deep_chain_reads_answers` and
/// `a_chain_reading_each_link_twice_answers` here fail without it, as do
/// `it_reads_a_concept_every_link_of_a_deep_chain_reads` and
/// `it_reads_a_deep_chain_reading_each_concept_a_few_times` in
/// `dialog-query`'s nesting tests.
#[dialog_common::test]
async fn a_recursive_concept_under_a_deep_chain_answers() -> Result<()> {
    let graph = r#"
(concept :g/edge :the xyz.g/edge :as entity)
(concept :g/reach :the xyz.g/reach :as {:to entity})
(assert (node:a :g/edge* node:b))
(assert (node:b :g/edge* node:c))
(rule (deduce (?x :g/reach* {:to ?y})) (?x :g/edge* ?y))
(rule (deduce (?x :g/reach* {:to ?z})) (?x :g/reach* {:to ?y}) (?y :g/edge* ?z))
"#;
    for depth in [10usize, 60] {
        let end = depth - 1;
        assert_eq!(
            answers(
                &[
                    BASE.to_string(),
                    graph.to_string(),
                    links(depth, "(?x :g/reach* {:to ?v})", "")
                ],
                &format!("(select (?x :chain/c{end}* {{:v ?v}}))"),
            )
            .await?,
            vec![
                format!("(node:a :chain/c{end}* {{:v node:b}})"),
                format!("(node:a :chain/c{end}* {{:v node:c}})"),
                format!("(node:b :chain/c{end}* {{:v node:c}})"),
            ],
            "a chain {depth} deep"
        );
    }
    Ok(())
}

/// Every link of a chain negating a read of one derived concept answers:
/// the concept is read at every link, beneath reads of other concepts.
///
/// What this pins is the rows: a negation at every link of a chain of
/// handed reads holds nothing back. The negated read is collected where
/// it is asked, never beneath a read of the same concept, so the test
/// passes with the marking of a read feeding another its input taken
/// out; the tests named on `a_recursive_concept_under_a_deep_chain_answers`
/// are the ones that fail without it.
#[dialog_common::test]
async fn a_chain_negating_one_concept_at_every_link_answers() -> Result<()> {
    let flag = r#"(concept :chain/flag :the xyz.chain/flag :as text)
(rule (deduce (?x :chain/flag* "f")) (?x :chain/tag* {:t "nope"}))"#;
    for depth in [10usize, 60] {
        assert_eq!(
            answers(
                &[
                    BASE.to_string(),
                    flag.to_string(),
                    links(depth, "(?x :chain/base ?v)", "(unless (?x :chain/flag* _))"),
                ],
                &format!("(select (?x :chain/c{}* {{:v ?v}}))", depth - 1),
            )
            .await?,
            one(depth, "\"one\""),
            "a chain {depth} deep"
        );
    }
    Ok(())
}

/// Diamonds beneath a deep chain answer: each `dN` reads `lN` and `rN`,
/// both reading `d(N-1)`, so every `d` is read twice, once on each side.
///
/// What this pins is the rows: a concept reached by two paths answers
/// once per row. The two reads of a `d` are on different sides of a
/// diamond, neither beneath the other, so the test passes with the
/// marking of a read feeding another its input taken out; the tests
/// named on `a_recursive_concept_under_a_deep_chain_answers` are the
/// ones that fail without it.
#[dialog_common::test]
async fn diamonds_under_a_deep_chain_answer() -> Result<()> {
    let mut text = String::new();
    for at in 0..6 {
        let previous = match at {
            0 => "(?x :chain/base ?v)".to_string(),
            _ => format!("(?x :chain/d{}* {{:v ?v}})", at - 1),
        };
        text.push_str(&format!(
            "(concept :chain/l{at} :the xyz.chain/l{at} :as {{:v any}})
             (rule (deduce (?x :chain/l{at}* {{:v ?v}})) {previous})\n(concept :chain/r{at} :the xyz.chain/r{at} :as {{:v any}})
             (rule (deduce (?x :chain/r{at}* {{:v ?v}})) {previous})\n(concept :chain/d{at} :the xyz.chain/d{at} :as {{:v any}})
             (rule (deduce (?x :chain/d{at}* {{:v ?v}})) (?x :chain/l{at}* {{:v ?v}}) (?x :chain/r{at}* {{:v ?v}}))\n"
        ));
    }
    text.push_str(&links(60, "(?x :chain/d5* {:v ?v})", ""));
    assert_eq!(
        answers(
            &[BASE.to_string(), text],
            "(select (?x :chain/c59* {:v ?v}))"
        )
        .await?,
        one(60, "\"one\"")
    );
    Ok(())
}

/// A keyed collection, with a rule concluding into it, read at every
/// link of a deep chain answers.
#[dialog_common::test]
async fn a_keyed_read_at_every_link_of_a_deep_chain_answers() -> Result<()> {
    let keyed = r#"
(concept :list/item :the xyz.list.item :as {text entity})
(concept :todo/title :the xyz.todo/title :as text)
(assert (todo:a :todo/title "a"))
(rule (deduce (list:todos :list/item* {?title ?t})) (?t :todo/title ?title))
(concept :list/keyed :the demo.list/keyed :as {:key text :member entity})
(rule (deduce (?l :list/keyed* {:key ?k :member ?r})) (?l :list/item* {?k ?r}))
"#;
    let mut text = String::new();
    for at in 0..60 {
        let previous = match at {
            0 => "(?x :list/keyed* {:key ?v :member _})".to_string(),
            _ => format!(
                "(?x :chain/c{}* {{:v ?v}}) (?x :list/keyed* {{:key _ :member _}})",
                at - 1
            ),
        };
        text.push_str(&format!(
            "(concept :chain/c{at} :the xyz.chain/c{at} :as {{:v any}})
             (rule (deduce (?x :chain/c{at}* {{:v ?v}})) {previous})\n"
        ));
    }
    assert_eq!(
        answers(
            &[keyed.to_string(), text],
            "(select (?x :chain/c59* {:v ?v}))"
        )
        .await?,
        vec!["(list:todos :chain/c59* {:v \"a\"})".to_string()]
    );
    Ok(())
}

/// One concept with two definitions, polled together: a merge of 31
/// derived attributes each read through a chain twenty deep, and a
/// definition answering at once for every entity. Both definitions
/// answer and each node has its row, whichever is polled first. Each
/// variant adds a relation, so each program is told apart.
///
/// What this pins is the rows of the two definitions together. It does
/// not pin the wake of a read the outermost read lets go of: it passes
/// with that wake taken out, since here the reads waiting are polled
/// again by the task that polls the select. The wake is pinned in
/// `dialog-query`'s nesting tests, by
/// `it_answers_a_read_let_go_beneath_a_select`,
/// `it_answers_a_read_let_go_beneath_stream_select` and
/// `it_lets_go_of_a_read_whose_waker_drops_the_read_beside_it`, which
/// fail without it.
#[dialog_common::test]
async fn a_shallow_definition_beside_a_wide_deep_merge_answers() -> Result<()> {
    let base = r#"
(concept :chain/base :the xyz.chain/base :as text)
(assert (node:a :chain/base "one"))
(assert (node:b :chain/base "two"))
(assert (node:c :chain/base "three"))
(assert (node:d :chain/base "four"))
"#;
    let width = 31usize;
    for variant in 0..4usize {
        let mut text = links(20, "(?x :chain/base ?v)", "");
        text.push_str(&format!(
            "(concept :chain/k{variant} :the xyz.chain/k{variant} :as text)\n"
        ));
        for node in ["a", "b", "c", "d"] {
            text.push_str(&format!("(assert (node:{node} :chain/k{variant} \"k\"))\n"));
        }
        let mut fields = Vec::new();
        let mut reads = Vec::new();
        for k in 0..width {
            text.push_str(&format!(
                "(concept :chain/f{k} :the xyz.chain/f{k} :as text)\n(rule (deduce (?x :chain/f{k}* ?v)) (?x :chain/c19* {{:v ?v}}))\n"
            ));
            fields.push(format!(":f{k}"));
            reads.push(format!("(?x :chain/f{k}* ?v{k})"));
        }
        text.push_str(&format!(
            "(concept :chain/big :the xyz.chain/big :as {{{}}})\n(rule (deduce (?x :chain/big* {{{}}})) {})\n(rule (deduce (?x :chain/big* {{{}}})) (?x :chain/base ?v) (?x :chain/k{variant} _))\n",
            fields.iter().map(|f| format!("{f} text")).collect::<Vec<_>>().join(" "),
            fields
                .iter()
                .enumerate()
                .map(|(k, f)| format!("{f} ?v{k}"))
                .collect::<Vec<_>>()
                .join(" "),
            reads.join(" "),
            fields.iter().map(|f| format!("{f} ?v")).collect::<Vec<_>>().join(" "),
        ));
        let rows = answers(
            &[base.to_string(), text],
            "(select (?x :chain/big* {:f0 ?v}))",
        )
        .await?;
        let found = [
            ("node:a", "one"),
            ("node:b", "two"),
            ("node:c", "three"),
            ("node:d", "four"),
        ]
        .into_iter()
        .filter(|(node, value)| {
            rows.iter().any(|row| {
                row.contains(&format!("{node} :chain/big*"))
                    && row.contains(&format!(":f0 \"{value}\""))
            })
        })
        .count();
        assert_eq!(rows.len(), 4, "variant {variant}: {rows:?}");
        assert_eq!(found, 4, "variant {variant}: each node its value: {rows:?}");
    }
    Ok(())
}

/// A claimed relation whose concept reads a derived concept (`tag2*`
/// reads `d*`), or a concept doing so without a claim (`tag3*` reads
/// `e*`), read at every link of a chain, before or after the link it
/// follows, answers: something is derived beneath the relation's read at
/// every link.
#[dialog_common::test]
async fn a_relation_whose_rule_reads_a_derived_concept_at_every_link_answers() -> Result<()> {
    let defs = r#"
(concept :chain/base :the xyz.chain/base :as text)
(assert (node:a :chain/base "one"))
(concept :chain/d :the xyz.chain/d :as {:v text})
(rule (deduce (?x :chain/d* {:v ?v})) (?x :chain/base ?v))
(concept :chain/tag2 :the xyz.chain/tag2 :as {:t text})
(rule (deduce (?x :chain/tag2* {:t ?t})) (?x :chain/d* {:v ?t}))
(concept :chain/e :the xyz.chain/e :as {:v text})
(rule (deduce (?x :chain/e* {:v ?v})) (?x :chain/base ?v))
(concept :chain/tag3 :the xyz.chain/tag3 :as {:t any})
(rule (deduce (?x :chain/tag3* {:t ?t})) (?x :chain/e* {:v ?t}))
"#;
    for depth in [5usize, 60] {
        for shared in ["(?x :chain/tag2* {:t _})", "(?x :chain/tag3* {:t _})"] {
            for first in [false, true] {
                let mut text = String::new();
                for at in 0..depth {
                    let previous = match at {
                        0 => "(?x :chain/base ?v)".to_string(),
                        _ => format!("(?x :chain/c{}* {{:v ?v}})", at - 1),
                    };
                    let body = match first {
                        true => format!("{shared} {previous}"),
                        false => format!("{previous} {shared}"),
                    };
                    text.push_str(&format!(
                        "(concept :chain/c{at} :the xyz.chain/c{at} :as {{:v any}})
                     (rule (deduce (?x :chain/c{at}* {{:v ?v}})) {body})\n"
                    ));
                }
                assert_eq!(
                    answers(
                        &[defs.to_string(), text],
                        &format!("(select (?x :chain/c{}* {{:v ?v}}))", depth - 1),
                    )
                    .await?,
                    one(depth, "\"one\""),
                    "{depth} deep, {shared}, first {first}"
                );
            }
        }
    }
    Ok(())
}
