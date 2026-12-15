//! Throwaway review probes for feat/m1-keyed-read W1 (ReadsItself heuristic).
#![allow(deprecated)]

use anyhow::Result;
use dialog_notation::{Analyzer, apply, check};
use dialog_peer::helpers::{test_repo, test_session_with_peer};

const BASE: &str = r#"
(claim (:chain/base text) :xyz.chain/base)
(assert (node:a :chain/base "one"))
(claim (:chain/tag* {:t text}) :xyz.chain/tag)
(concept (?x :chain/tag* {:t ?t}) (?x :chain/base ?t))
"#;

async fn run(label: &str, docs: &[String], select: &str) -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    for doc in docs {
        let checked = check(&mut analyzer, doc);
        if let Some(r) = checked.refusals().next() {
            eprintln!("PROBE {label}: REFUSED at check: {}", r.message);
            return Ok(());
        }
        apply(&branch, &checked, &operator).await?;
    }
    let checked = check(&mut analyzer, select);
    if let Some(r) = checked.refusals().next() {
        eprintln!("PROBE {label}: select REFUSED: {}", r.message);
        return Ok(());
    }
    let applied = apply(&branch, &checked, &operator).await?;
    for form in applied.answers.forms {
        match form.answered {
            Ok(rows) => eprintln!(
                "PROBE {label}: ANSWERED {:?} left_out={:?}",
                rows.iter().map(ToString::to_string).collect::<Vec<_>>(),
                form.left_out
            ),
            Err(e) => eprintln!("PROBE {label}: FAILED {e:?}"),
        }
    }
    Ok(())
}

/// Each link reads the previous one and a shared concept, in the order given.
fn chain(depth: usize, shared_first: bool) -> String {
    let mut text = String::new();
    for at in 0..depth {
        let prev = match at {
            0 => "(?x :chain/base ?v)".to_string(),
            _ => format!("(?x :chain/c{}* {{:v ?v}})", at - 1),
        };
        let shared = "(?x :chain/tag* {:t _})";
        let body = if shared_first {
            format!("{shared} {prev}")
        } else {
            format!("{prev} {shared}")
        };
        text.push_str(&format!("(concept (?x :chain/c{at}* {{:v ?v}}) {body})\n"));
    }
    text
}

#[dialog_common::test]
async fn pb1_shared_concept_read_at_every_level() -> Result<()> {
    for depth in [30usize, 60, 120] {
        for shared_first in [false, true] {
            run(
                &format!("depth {depth} shared_first {shared_first}"),
                &[BASE.to_string(), chain(depth, shared_first)],
                &format!("(select (?x :chain/c{}* {{:v ?v}}))", depth - 1),
            )
            .await?;
        }
    }
    Ok(())
}

/// A body reading one derived concept many times (a wide self-join) at
/// the end of a chain.
#[dialog_common::test]
async fn pb2_wide_self_join_under_a_chain() -> Result<()> {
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
        run(
            &format!("wide depth {depth} width {width}"),
            &[BASE.to_string(), text],
            "(select (?x :chain/wide* {:v ?v}))",
        )
        .await?;
    }
    Ok(())
}

/// A concept merging `width` derived attributes of one entity, each
/// derived from the end of a 20-deep chain.
#[dialog_common::test]
async fn pb8_wide_merge_under_depth() -> Result<()> {
    let width: usize = std::env::var("WIDTH")
        .ok()
        .and_then(|w| w.parse().ok())
        .unwrap_or(31);
    let mut text = chain(20, false);
    let mut fields = Vec::new();
    let mut reads = Vec::new();
    for k in 0..width {
        text.push_str(&format!(
            "(claim (:chain/f{k}* text) :xyz.chain/f{k})\n(deduce (?x :chain/f{k}* ?v) (?x :chain/c19* {{:v ?v}}))\n"
        ));
        fields.push(format!(":f{k} ?v{k}"));
        reads.push(format!("(?x :chain/f{k}* ?v{k})"));
    }
    text.push_str(&format!(
        "(claim (:chain/big* {{{}}}) :xyz.chain/big)\n(concept (?x :chain/big* {{{}}}) {})\n",
        fields
            .iter()
            .map(|f| format!("{} text", f.split(' ').next().unwrap()))
            .collect::<Vec<_>>()
            .join(" "),
        fields.join(" "),
        reads.join(" ")
    ));
    run(
        &format!("wide merge width {width}"),
        &[BASE.to_string(), text],
        "(select (?x :chain/big* {:f0 ?v}))",
    )
    .await?;
    Ok(())
}

/// A ladder: each link reads the previous link twice.
#[dialog_common::test]
async fn pb3_ladder() -> Result<()> {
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
    run(
        "ladder 60",
        &[BASE.to_string(), text],
        &format!("(select (?x :chain/c{}* {{:v ?v}}))", depth - 1),
    )
    .await?;
    Ok(())
}

/// A's PA7 without folds: two concepts reading each other's relation, one
/// document (aborts with a stack overflow on feat/m1-legacy-removal).
#[dialog_common::test]
async fn pb7_mutual_concepts_one_document() -> Result<()> {
    let text = r#"(claim (:board/name text) :app.board/name)
(assert (b:1 :board/name "Home"))
(claim (:p/a {:n any}) :app.p/a)
(claim (:p/b {:n any}) :app.p/b)
(concept (?b :p/a {:n ?n}) (?b :board/name _) (?b :p/b {:n ?n}))
(concept (?b :p/b {:n ?n}) (?b :board/name _) (?b :p/a {:n ?n}))"#;
    run("PB7 mutual p/a", &[text.to_string()], "(select (?b :p/a ?v))").await?;
    run(
        "PB7 mutual p/a then board",
        &[text.to_string()],
        "(select (?b :board/name ?m))",
    )
    .await?;
    Ok(())
}

/// B6: a negation "cycle" closed only through a written-only read
/// (`:deduced false`), which evaluation never follows into a rule, and
/// the same through an ordinary read (a true cycle), in every order.
#[dialog_common::test]
async fn pb6_written_only_cycle() -> Result<()> {
    let claims = r#"(claim (:x/a* text) {:the :xyz.x/a :cardinality :many})
(claim (:x/b* text) {:the :xyz.x/b :cardinality :many})
(claim (:x/c text) :xyz.x/c)
(assert (e:1 :x/a* "w")) (assert (e:1 :x/c "c")) (assert (e:2 :x/c "c"))"#;
    for (kind, deduced) in [("written-only", " :deduced false"), ("plain", "")] {
        let r1 = format!(
            "(deduce {{:when #{{(_ claim/many {{:the :xyz.x/a :of ?e :is ?v{deduced}}})}} :assert #{{(_ claim/many {{:the :xyz.x/b :of ?e :is ?v}})}}}})"
        );
        let r3 = "(deduce (?e :x/a* \"n\") (?e :x/c _) (unless (?e :x/b* _)))".to_string();
        for (order, docs) in [
            ("one doc", vec![claims.to_string(), format!("{r1}\n{r3}")]),
            ("r1 then r3", vec![claims.to_string(), r1.clone(), r3.clone()]),
            ("r3 then r1", vec![claims.to_string(), r3.clone(), r1.clone()]),
        ] {
            for select in [
                "(select (?e :x/b* ?v))",
                "(select (?e :x/a* ?v))",
                "(select (dialog.rule/quarantined of: ?r is: ?v))",
            ] {
                run(&format!("B6 {kind} {order} {select}"), &docs, select).await?;
            }
        }
    }
    Ok(())
}
