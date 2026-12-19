//! Reviewer probes (temporary, round 3).
use anyhow::Result;
use dialog_notation::LeftOut;
use std::collections::BTreeMap;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

async fn submitted(notebook: &mut Notebook, text: &str) -> Result<()> {
    let (_, diagnostics) = notebook.submit(text).await?;
    anyhow::ensure!(diagnostics.is_empty(), "{diagnostics:?}");
    Ok(())
}

async fn read(notebook: &mut Notebook, select: &str) -> Result<(Vec<String>, Vec<String>)> {
    let (answers, diagnostics) = notebook.submit(select).await?;
    let mut other = Vec::new();
    for diagnostic in diagnostics {
        match diagnostic.left_out {
            Some(LeftOut::Rule { rule, .. }) => other.push(format!("left out {rule}")),
            _ => other.push(format!("{diagnostic:?}")),
        }
    }
    other.sort();
    other.dedup();
    Ok((answers, other))
}

async fn quarantined(notebook: &mut Notebook) -> Result<Vec<String>> {
    Ok(read(
        notebook,
        "(claim (:rule/quarantined entity) :dialog.rule/quarantined)
         (select (?r :rule/quarantined ?c))",
    )
    .await?
    .0)
}

type Outcome = (BTreeMap<String, (Vec<String>, Vec<String>)>, Vec<String>);

/// Every end read first, then every end; prints and returns whether all
/// first-ends agree on rows, left-out rules and quarantine.
async fn run(name: &str, prelude: &str, rules: &[&str], ends: &[&str]) -> Result<bool> {
    let mut seen: Vec<(String, Outcome)> = Vec::new();
    for first in ends {
        let mut notebook = Notebook::open().await?;
        submitted(&mut notebook, prelude).await?;
        for rule in rules {
            submitted(&mut notebook, rule).await?;
        }
        println!("== {name}: first {first}");
        let mut out = BTreeMap::new();
        let (r, o) = read(&mut notebook, first).await?;
        println!("  FIRST {first}\n    -> {r:?} {o:?}");
        for select in ends.iter() {
            let (rows, other) = read(&mut notebook, select).await?;
            println!("  {select}\n    -> {rows:?} {other:?}");
            out.insert(select.to_string(), (rows, other));
        }
        let q = quarantined(&mut notebook).await?;
        println!("  quarantined: {q:?}");
        if out.get(*first).map(|x| &x.0) != Some(&r) {
            println!("  !! first read answered differently from its repeat");
        }
        seen.push((first.to_string(), (out, q)));
    }
    let agree = seen.windows(2).all(|w| w[0].1 == w[1].1);
    println!("## {name}: {}", if agree { "AGREE" } else { "DISAGREE" });
    Ok(agree)
}

const TAGS: &str = r#"
(claim (:todo/meta* {text text}) :xyz.todo)
(claim (:todo/title text) :xyz.todo/title)
(claim (:todo/done text) :xyz.todo/done)
(claim (:todo/tag* text) :xyz.todo/tag)
(claim (:todo/flag text) :xyz.todo/flag)
(claim (:todo/hot text) :xyz.todo/hot)
(assert (todo:x :todo/title "b"))
(assert (todo:y :todo/title "c"))
"#;

/// A: R = todo/tag has one own rule, set aside by its own negation cycle;
/// with it aside the runtime read of R falls through to the collection,
/// closing hot -> tag -> meta{"tag"} -> not hot.
#[dialog_common::test]
async fn probe_a_fall_through_after_own_rule_set_aside() -> Result<()> {
    let ok = run(
        "A",
        TAGS,
        &[
            r#"(deduce (?t :todo/tag* "q") (?t :todo/title _) (unless (?t :todo/tag* "q")))"#,
            r#"(deduce (?t :todo/meta* {"tag" "x"}) (?t :todo/title _) (unless (?t :todo/hot "y")))"#,
            r#"(deduce (?t :todo/hot "y") (?t :todo/tag* "x"))"#,
        ],
        &[
            "(select (?t :todo/hot ?v))",
            "(select (?t :todo/tag* ?v))",
            r#"(select (?t :todo/meta* {"tag" ?v}))"#,
            "(select (?t :todo/meta* {?k ?v}))",
        ],
    )
    .await?;
    anyhow::ensure!(ok, "A disagrees");
    Ok(())
}

/// B: a variable-key head, and a relation with no rules of its own read
/// under it: a negation cycle through the any node.
#[dialog_common::test]
async fn probe_b_any_node_through_plain_relation() -> Result<()> {
    let ok = run(
        "B",
        TAGS,
        &[
            r#"(deduce (?t :todo/done "y") (?t :todo/flag "v"))"#,
            r#"(deduce (?t :todo/meta* {?k "v"}) (?t :todo/title ?k) (unless (?t :todo/done _)))"#,
        ],
        &[
            "(select (?t :todo/done ?v))",
            "(select (?t :todo/flag ?v))",
            r#"(select (?t :todo/meta* {"flag" ?v}))"#,
            r#"(select (?t :todo/meta* {"b" ?v}))"#,
            "(select (?t :todo/meta* {?k ?v}))",
        ],
    )
    .await?;
    anyhow::ensure!(ok, "B disagrees");
    Ok(())
}

/// C: a plain relation with a rule of its own reading the collection's
/// entry of its own name, and the entry concluded under its negation.
#[dialog_common::test]
async fn probe_c_relation_reads_entry_of_its_name() -> Result<()> {
    let r1 = r#"(deduce (?t :todo/tag* "a") (?t :todo/meta* {"tag" _}))"#;
    let c1 = r#"(deduce (?t :todo/meta* {"tag" "c"}) (?t :todo/title _) (unless (?t :todo/tag* "a")))"#;
    let ends = [
        "(select (?t :todo/tag* ?v))",
        r#"(select (?t :todo/meta* {"tag" ?v}))"#,
        "(select (?t :todo/meta* {?k ?v}))",
    ];
    let a = run("C r1,c1", TAGS, &[r1, c1], &ends).await?;
    let b = run("C c1,r1", TAGS, &[c1, r1], &ends).await?;
    anyhow::ensure!(a && b, "C disagrees");
    Ok(())
}

/// E: an entry concluded under a negation of the plain relation of its
/// own name, which has no rules of its own.
#[dialog_common::test]
async fn probe_e_self_negation_through_plain_name() -> Result<()> {
    let ok = run(
        "E",
        TAGS,
        &[r#"(deduce (?t :todo/meta* {"flag" "c"}) (?t :todo/title _) (unless (?t :todo/flag _)))"#],
        &[
            "(select (?t :todo/flag ?v))",
            r#"(select (?t :todo/meta* {"flag" ?v}))"#,
            "(select (?t :todo/meta* {?k ?v}))",
        ],
    )
    .await?;
    anyhow::ensure!(ok, "E disagrees");
    Ok(())
}

/// H: a plain relation with its own rule reading the collection at a
/// variable key, and a variable-key head under its negation.
#[dialog_common::test]
async fn probe_h_variable_key_read_and_head() -> Result<()> {
    let ok = run(
        "H",
        TAGS,
        &[
            r#"(deduce (?t :todo/tag* "a") (?t :todo/meta* {?k _}))"#,
            r#"(deduce (?t :todo/meta* {?k "z"}) (?t :todo/title ?k) (unless (?t :todo/tag* "a")))"#,
        ],
        &[
            "(select (?t :todo/tag* ?v))",
            r#"(select (?t :todo/meta* {"b" ?v}))"#,
            "(select (?t :todo/meta* {?k ?v}))",
        ],
    )
    .await?;
    anyhow::ensure!(ok, "H disagrees");
    Ok(())
}

/// I: plain relation R with own rules AND the collection concluding R's
/// entry: what does a plain read of R answer vs the entry read?
#[dialog_common::test]
async fn probe_i_semantics_of_shadowed_entry() -> Result<()> {
    run(
        "I",
        TAGS,
        &[
            r#"(deduce (?t :todo/tag* "own") (?t :todo/title "b"))"#,
            r#"(deduce (?t :todo/meta* {"tag" "coll"}) (?t :todo/title "c"))"#,
        ],
        &[
            "(select (?t :todo/tag* ?v))",
            r#"(select (?t :todo/meta* {"tag" ?v}))"#,
        ],
    )
    .await?;
    Ok(())
}

/// J: a relation with no rules of its own whose entry the collection
/// concludes: does a top-level read of the relation see it, and a body
/// read?
#[dialog_common::test]
async fn probe_j_fall_through_top_level_and_body() -> Result<()> {
    run(
        "J",
        TAGS,
        &[
            r#"(deduce (?t :todo/meta* {"flag" "z"}) (?t :todo/title "b"))"#,
            r#"(deduce (?t :todo/hot "y") (?t :todo/flag "z"))"#,
        ],
        &[
            "(select (?t :todo/flag ?v))",
            r#"(select (?t :todo/meta* {"flag" ?v}))"#,
            "(select (?t :todo/hot ?v))",
        ],
    )
    .await?;
    Ok(())
}

/// K: as C without the negation: a relation with a rule of its own
/// reading the entry of its own name, beside a collection rule concluding
/// that entry.
#[dialog_common::test]
async fn probe_k_body_entry_read_vs_top_level() -> Result<()> {
    run(
        "K",
        TAGS,
        &[
            r#"(deduce (?t :todo/tag* "a") (?t :todo/meta* {"tag" _}))"#,
            r#"(deduce (?t :todo/meta* {"tag" "c"}) (?t :todo/title "b"))"#,
            r#"(deduce (?t :todo/hot "y") (?t :todo/meta* {"tag" "c"}))"#,
        ],
        &[
            "(select (?t :todo/tag* ?v))",
            r#"(select (?t :todo/meta* {"tag" ?v}))"#,
            "(select (?t :todo/hot ?v))",
        ],
    )
    .await?;
    Ok(())
}

/// K2: K without the rule of `todo/tag`.
#[dialog_common::test]
async fn probe_k2_without_relation_rule() -> Result<()> {
    run(
        "K2",
        TAGS,
        &[
            r#"(deduce (?t :todo/meta* {"tag" "c"}) (?t :todo/title "b"))"#,
            r#"(deduce (?t :todo/hot "y") (?t :todo/meta* {"tag" "c"}))"#,
        ],
        &[
            "(select (?t :todo/tag* ?v))",
            r#"(select (?t :todo/meta* {"tag" ?v}))"#,
            "(select (?t :todo/hot ?v))",
        ],
    )
    .await?;
    Ok(())
}

/// L: the author's flagged edge, spelled in notation: a rule reading two
/// relations of one entity in one premise, one of them an entry the
/// collection concludes under a negation of what the rule concludes.
#[dialog_common::test]
async fn probe_l_multi_field_premise() -> Result<()> {
    let ends = [
        "(select (?t :todo/hot ?v))",
        r#"(select (?t :todo/meta* {"flag" ?v}))"#,
        "(select (?t :todo/flag ?v))",
        "(select (?t :todo/meta* {?k ?v}))",
    ];
    let c = r#"(deduce (?t :todo/meta* {"flag" "z"}) (?t :todo/title _) (unless (?t :todo/hot "y")))"#;
    let one = run(
        "L one premise",
        TAGS,
        &[c, r#"(deduce (?t :todo/hot "y") (?t :todo/title ?x :todo/flag "z"))"#],
        &ends,
    )
    .await?;
    let two = run(
        "L two premises",
        TAGS,
        &[c, r#"(deduce (?t :todo/hot "y") (?t :todo/title ?x) (?t :todo/flag "z"))"#],
        &ends,
    )
    .await?;
    anyhow::ensure!(one && two, "L disagrees");
    Ok(())
}
