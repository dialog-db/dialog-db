//! Not for merging. Concepts that pass one value to each other (#1326), in
//! every order and every split into documents, and pulled: how many ways
//! there are to answer, and what is set aside in each.
//!
//! `cargo test -p dialog-notation --test suite -- --nocapture ring::`

use std::collections::BTreeMap;

use anyhow::Result;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

struct Program {
    name: &'static str,
    claims: &'static str,
    rules: &'static [&'static str],
    facts: &'static str,
    reads: &'static [&'static str],
}

const PROGRAMS: &[Program] = &[
    Program {
        name: "issue, no claims",
        claims: "(claim (:c/k keyword) :xyz.c/k)",
        rules: &[
            "(concept (?x :k/b {:m ?v}) (?x :c/k ?v))",
            "(concept (?x :k/r {:m ?v}) (?x :k/b {:m ?v}))",
            "(concept (?x :k/b {:m ?v}) (?x :k/r {:m ?v}))",
        ],
        facts: "(assert (x:1 :c/k :a))",
        reads: &["(select (?x :k/r {:m ?v}))", "(select (?x :k/b {:m ?v}))"],
    },
    Program {
        name: "issue, claims written",
        claims: "(claim (:c/k keyword) :xyz.c/k)
            (claim (:k/b {:m keyword}) :xyz.k/b) (claim (:k/r {:m keyword}) :xyz.k/r)",
        rules: &[
            "(concept (?x :k/b {:m ?v}) (?x :c/k ?v))",
            "(concept (?x :k/r {:m ?v}) (?x :k/b {:m ?v}))",
            "(concept (?x :k/b {:m ?v}) (?x :k/r {:m ?v}))",
        ],
        facts: "(assert (x:1 :c/k :a))",
        reads: &["(select (?x :k/r {:m ?v}))", "(select (?x :k/b {:m ?v}))"],
    },
    Program {
        name: "relations of one value",
        claims: "(claim (:c/k keyword) :xyz.c/k)
            (claim (:k/b keyword) :xyz.k/b) (claim (:k/r keyword) :xyz.k/r)",
        rules: &[
            "(deduce (?x :k/b ?v) (?x :c/k ?v))",
            "(deduce (?x :k/r ?v) (?x :k/b ?v))",
            "(deduce (?x :k/b ?v) (?x :k/r ?v))",
        ],
        facts: "(assert (x:1 :c/k :a))",
        reads: &["(select (?x :k/r ?v))", "(select (?x :k/b ?v))"],
    },
    Program {
        name: "through an option",
        claims: "(claim (:c/k keyword) :xyz.c/k)
            (claim (:k/b keyword) :xyz.k/b) (claim (:k/r {:m (option keyword)}) :xyz.k/r)",
        rules: &[
            "(deduce (?x :k/b ?v) (?x :c/k ?v))",
            "(concept (?x :k/r {:m (option ?v)}) (?x :c/k _) (?x :k/b (option ?v)))",
            "(deduce (?x :k/b ?v) (?x :k/r {:m ?v}))",
        ],
        facts: "(assert (x:1 :c/k :a))",
        reads: &["(select (?x :k/r ?v))", "(select (?x :k/b ?v))"],
    },
    Program {
        name: "through an unless",
        claims: "(claim (:c/k keyword) :xyz.c/k)
            (claim (:k/b keyword) :xyz.k/b) (claim (:k/r keyword) :xyz.k/r)",
        rules: &[
            "(deduce (?x :k/b ?v) (?x :c/k ?v) (unless (?x :k/r ?v)))",
            "(deduce (?x :k/r ?v) (?x :k/b ?v))",
            "(deduce (?x :k/b ?v) (?x :k/r ?v))",
        ],
        facts: "(assert (x:1 :c/k :a))",
        reads: &["(select (?x :k/r ?v))", "(select (?x :k/b ?v))"],
    },
];

const CLAIMS: &str = "(claim (:rule/error* text) :dialog.rule/error)
    (claim (:rule/quarantined* entity) :dialog.rule/quarantined)";

async fn outcome(notebook: &mut Notebook, reads: &[&str]) -> Result<String> {
    let mut said = Vec::new();
    for read in reads {
        said.push(match notebook.submit(read).await {
            Ok((rows, _)) => format!("{rows:?}"),
            Err(error) => format!("error {error}"),
        });
    }
    let (aside, _) = notebook
        .submit("(select (?r :rule/quarantined* ?c))")
        .await?;
    let (errors, _) = notebook.submit("(select (?r :rule/error* ?c))").await?;
    said.push(format!("{} aside, {} errors", aside.len(), errors.len()));
    said.push(match errors.first() {
        Some(error) => format!("{error}"),
        None => String::new(),
    });
    Ok(said.join(" | "))
}

#[dialog_common::test]
async fn ring() -> Result<()> {
    let orders = [
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ];
    let splits: [&[usize]; 4] = [&[3], &[1, 2], &[2, 1], &[1, 1, 1]];
    for program in PROGRAMS {
        let mut seen: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for order in orders {
            for split in splits {
                let name = format!("{order:?}{split:?}");
                let (mut one, mut other) = Notebook::open_two().await?;
                one.submit(CLAIMS).await?;
                one.submit(program.claims).await?;
                let mut refused = None;
                let mut at = 0;
                for length in split {
                    let text: Vec<&str> = order[at..at + length]
                        .iter()
                        .map(|rule| program.rules[*rule])
                        .collect();
                    at += length;
                    if let Err(error) = one.submit(&text.join("\n")).await {
                        refused = Some(format!("refused: {error}"));
                        break;
                    }
                }
                if let Some(refused) = refused {
                    seen.entry(refused.chars().take(160).collect())
                        .or_default()
                        .push(name);
                    continue;
                }
                one.submit(program.facts).await?;
                let here = outcome(&mut one, program.reads).await?;
                other
                    .branch
                    .set_upstream(&one.branch)
                    .perform(&other.operator)
                    .await?;
                other
                    .branch
                    .pull(dialog_repository::Download::MinimalRanges)
                    .perform(&other.operator)
                    .await?;
                // Its analyzer knows the names from what it reads.
                other.submit(CLAIMS).await?;
                other.submit(program.claims).await?;
                let there = outcome(&mut other, program.reads).await?;
                let there = match there == here {
                    true => "the same pulled".to_string(),
                    false => format!("PULLED OTHERWISE {there}"),
                };
                seen.entry(format!("{here} || {there}"))
                    .or_default()
                    .push(name);
            }
        }
        println!("RING {}: {} outcomes", program.name, seen.len());
        for (outcome, names) in seen {
            println!(
                "RING    {} x {outcome}\nRING        {}",
                names.len(),
                names.join(" ")
            );
        }
    }
    Ok(())
}
