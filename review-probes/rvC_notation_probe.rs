//! Review probes (rvC) for 35ae6d732: false ReadsItself on acyclic
//! programs, and lost wakes. Copy to rust/dialog-notation/tests/ to run.
#![allow(deprecated)]

use anyhow::Result;
use dialog_notation::{Analyzer, apply, check};
use dialog_peer::helpers::{test_repo, test_session_with_peer};

/// Kills the process if a probe hangs: a lost wake shows as no progress.
fn watchdog(label: &'static str, secs: u64) {
    std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_secs(secs));
        eprintln!("PROBE {label}: HANG (no answer after {secs}s)");
        std::process::exit(3);
    });
}

const BASE: &str = r#"
(claim (:chain/base text) :xyz.chain/base)
(assert (node:a :chain/base "one"))
(claim (:chain/tag* {:t text}) :xyz.chain/tag)
(concept (?x :chain/tag* {:t ?t}) (?x :chain/base ?t))
"#;

/// c0 reads `first`, each cN reads c(N-1); `extra` is added to every link's body.
fn chain(depth: usize, first: &str, extra: &str) -> String {
    let mut text = String::new();
    for at in 0..depth {
        let previous = match at {
            0 => first.to_string(),
            _ => format!("(?x :chain/c{}* {{:v ?v}})", at - 1),
        };
        text.push_str(&format!(
            "(concept (?x :chain/c{at}* {{:v ?v}}) {previous} {extra})\n"
        ));
    }
    text
}

async fn run(label: &str, docs: &[String], select: &str) -> Result<String> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    for doc in docs {
        let checked = check(&mut analyzer, doc);
        if let Some(r) = checked.refusals().next() {
            let out = format!("REFUSED at check: {}", r.message);
            eprintln!("PROBE {label}: {out}");
            return Ok(out);
        }
        let applied = apply(&branch, &checked, &operator).await?;
        if !applied.diagnostics.is_empty() {
            eprintln!("PROBE {label}: diagnostics {:?}", applied.diagnostics);
        }
    }
    let checked = check(&mut analyzer, select);
    if let Some(r) = checked.refusals().next() {
        let out = format!("select REFUSED: {}", r.message);
        eprintln!("PROBE {label}: {out}");
        return Ok(out);
    }
    let applied = apply(&branch, &checked, &operator).await?;
    let mut out = String::new();
    for form in applied.answers.forms {
        match form.answered {
            Ok(rows) => {
                out = format!(
                    "ANSWERED {:?}",
                    rows.iter().map(ToString::to_string).collect::<Vec<_>>()
                )
            }
            Err(e) => out = format!("FAILED {e:?}"),
        }
    }
    eprintln!("PROBE {label}: {out}");
    Ok(out)
}

/// A recursive concept (sent to its fixpoint) read at the bottom of a
/// chain deeper than SUSPECT_FROM.
#[dialog_common::test]
async fn pc1_recursive_concept_under_deep_chain() -> Result<()> {
    let graph = r#"
(claim (:g/edge* entity) :xyz.g/edge)
(claim (:g/reach* {:to entity}) :xyz.g/reach)
(assert (node:a :g/edge* node:b))
(assert (node:b :g/edge* node:c))
(concept (?x :g/reach* {:to ?y}) (?x :g/edge* ?y))
(concept (?x :g/reach* {:to ?z}) (?x :g/reach* {:to ?y}) (?y :g/edge* ?z))
"#;
    for depth in [10usize, 60] {
        let text = chain(depth, "(?x :g/reach* {:to ?v})", "");
        run(
            &format!("pc1 recursive under chain {depth}"),
            &[BASE.to_string(), graph.to_string(), text],
            &format!("(select (?x :chain/c{}* {{:v ?v}}))", depth - 1),
        )
        .await?;
    }
    Ok(())
}

/// Every link negates a read of a shared derived concept.
#[dialog_common::test]
async fn pc2_negation_of_shared_concept_at_every_link() -> Result<()> {
    for depth in [10usize, 60] {
        let text = chain(
            depth,
            "(?x :chain/base ?v)",
            r#"(unless (?x :chain/flag* _))"#,
        );
        run(
            &format!("pc2 unless shared at every link {depth}"),
            &[
                BASE.to_string(),
                r#"(claim (:chain/flag* text) :xyz.chain/flag)
(deduce (?x :chain/flag* "f") (?x :chain/tag* {:t "nope"}))"#
                    .to_string(),
                text,
            ],
            &format!("(select (?x :chain/c{}* {{:v ?v}}))", depth - 1),
        )
        .await?;
    }
    Ok(())
}

/// Diamonds: every link reads the one before through two concepts.
#[dialog_common::test]
async fn pc3_diamonds_under_deep_chain() -> Result<()> {
    let mut text = String::new();
    // d0 reads base; dN reads l(N) and r(N), both read d(N-1).
    for at in 0..6 {
        let previous = match at {
            0 => "(?x :chain/base ?v)".to_string(),
            _ => format!("(?x :chain/d{}* {{:v ?v}})", at - 1),
        };
        text.push_str(&format!(
            "(concept (?x :chain/l{at}* {{:v ?v}}) {previous})\n(concept (?x :chain/r{at}* {{:v ?v}}) {previous})\n(concept (?x :chain/d{at}* {{:v ?v}}) (?x :chain/l{at}* {{:v ?v}}) (?x :chain/r{at}* {{:v ?v}}))\n"
        ));
    }
    text.push_str(&chain(60, "(?x :chain/d5* {:v ?v})", ""));
    run(
        "pc3 diamonds under chain 60",
        &[BASE.to_string(), text],
        "(select (?x :chain/c59* {:v ?v}))",
    )
    .await?;
    Ok(())
}

/// A fold over a shared concept at every link.
#[dialog_common::test]
async fn pc4_fold_at_every_link() -> Result<()> {
    let mut text = String::new();
    for at in 0..60 {
        let previous = match at {
            0 => "(?x :chain/base ?v)".to_string(),
            _ => format!("(?x :chain/c{}* {{:v ?v}})", at - 1),
        };
        text.push_str(&format!(
            "(claim (:chain/n{at} {{:n any}}) :xyz.chain/n{at})\n(concept (?x :chain/n{at} {{:n (count ?t)}}) {previous} (?x :chain/tag* {{:t ?t}}))\n(concept (?x :chain/c{at}* {{:v ?v}}) {previous} (?x :chain/n{at} {{:n _}}))\n"
        ));
    }
    run(
        "pc4 fold at every link 60",
        &[BASE.to_string(), text],
        "(select (?x :chain/c59* {:v ?v}))",
    )
    .await?;
    Ok(())
}

/// Keyed collection read at the bottom of a deep chain, with a deduce
/// concluding into the collection.
#[dialog_common::test]
async fn pc5_keyed_read_under_deep_chain() -> Result<()> {
    let keyed = r#"
(claim (:list/item* {text entity}) :xyz.list.item)
(claim (:todo/title text) :xyz.todo/title)
(assert (todo:a :todo/title "a"))
(deduce (list:todos :list/item* {?title ?t}) (?t :todo/title ?title))
(concept (?l :list/keyed* {:key ?k :member ?r}) (?l :list/item* {?k ?r}))
"#;
    let mut text = String::new();
    for at in 0..60 {
        let previous = match at {
            0 => "(?x :list/keyed* {:key ?v :member _})".to_string(),
            _ => format!("(?x :chain/c{}* {{:v ?v}}) (?x :list/keyed* {{:key _ :member _}})", at - 1),
        };
        text.push_str(&format!(
            "(concept (?x :chain/c{at}* {{:v ?v}}) {previous})\n"
        ));
    }
    run(
        "pc5 keyed read at every link 60",
        &[keyed.to_string(), text],
        "(select (?x :chain/c59* {:v ?v}))",
    )
    .await?;
    Ok(())
}

/// Lost wake: one concept with two definitions (a disjunction, polled by
/// `stream_select!`): a wide merge of 31 derived attributes each through
/// a chain 20 deep, and a definition answering at once for several
/// entities. The shallow branch yields while the deep one waits in the
/// driver, which lets it go without waking it.
#[dialog_common::test]
async fn pc6_disjunction_shallow_beside_wide_deep_merge() -> Result<()> {
    watchdog("pc6", 120);
    let base = r#"
(claim (:chain/base text) :xyz.chain/base)
(assert (node:a :chain/base "one"))
(assert (node:b :chain/base "two"))
(assert (node:c :chain/base "three"))
(assert (node:d :chain/base "four"))
"#;
    for variant in 0..8usize {
        let width = 31usize;
        let mut text = chain(20, "(?x :chain/base ?v)", "");
        text.push_str(&format!("(claim (:chain/k{variant} text) :xyz.chain/k{variant})\n"));
        for node in ["a", "b", "c", "d"] {
            text.push_str(&format!("(assert (node:{node} :chain/k{variant} \"k\"))\n"));
        }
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
            "(claim (:chain/big* {{{}}}) :xyz.chain/big)\n(concept (?x :chain/big* {{{}}}) {})\n(concept (?x :chain/big* {{{}}}) (?x :chain/base ?v) (?x :chain/k{variant} _))\n",
            fields.iter().map(|f| format!("{f} text")).collect::<Vec<_>>().join(" "),
            fields.iter().enumerate().map(|(k, f)| format!("{f} ?v{k}")).collect::<Vec<_>>().join(" "),
            reads.join(" "),
            fields.iter().map(|f| format!("{f} ?v")).collect::<Vec<_>>().join(" "),
        ));
        run(
            &format!("pc6 disjunction shallow beside deep merge {width} variant {variant}"),
            &[base.to_string(), text],
            "(select (?x :chain/big* {:f0 ?v}))",
        )
        .await?;
    }
    Ok(())
}

/// A claimed relation whose concept rule reads a derived concept, read
/// at every link of a deep chain (shared_reads' `tag*` reads only a
/// stored relation, so nothing is derived beneath its relation read).
#[dialog_common::test]
async fn pc7_claimed_relation_whose_rule_reads_a_derived_concept() -> Result<()> {
    let defs = r#"
(claim (:chain/base text) :xyz.chain/base)
(assert (node:a :chain/base "one"))
(claim (:chain/d* {:v text}) :xyz.chain/d)
(concept (?x :chain/d* {:v ?v}) (?x :chain/base ?v))
(claim (:chain/tag2* {:t text}) :xyz.chain/tag2)
(concept (?x :chain/tag2* {:t ?t}) (?x :chain/d* {:v ?t}))
(concept (?x :chain/e* {:v ?v}) (?x :chain/base ?v))
(concept (?x :chain/tag3* {:t ?t}) (?x :chain/e* {:v ?t}))
"#;
    for (depth, shared) in [
        (5usize, "(?x :chain/tag2* {:t _})"),
        (60, "(?x :chain/tag2* {:t _})"),
        (5, "(?x :chain/tag3* {:t _})"),
        (60, "(?x :chain/tag3* {:t _})"),
    ] {
        for first in [false, true] {
            let mut text = String::new();
            for at in 0..depth {
                let previous = match at {
                    0 => "(?x :chain/base ?v)".to_string(),
                    _ => format!("(?x :chain/c{}* {{:v ?v}})", at - 1),
                };
                let body = if first { format!("{shared} {previous}") } else { format!("{previous} {shared}") };
                text.push_str(&format!("(concept (?x :chain/c{at}* {{:v ?v}}) {body})\n"));
            }
            run(
                &format!("pc7 depth {depth} {shared} first={first}"),
                &[defs.to_string(), text],
                &format!("(select (?x :chain/c{}* {{:v ?v}}))", depth - 1),
            )
            .await?;
        }
    }
    // The relation read alone, with a deduce to the attribute read through it.
    Ok(())
}
