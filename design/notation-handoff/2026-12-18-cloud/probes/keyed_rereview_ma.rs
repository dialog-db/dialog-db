//! Reviewer probes (temporary).
use anyhow::Result;
use dialog_notation::LeftOut;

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

async fn run(name: &str, prelude: &str, rules: &[&str], ends: &[&str]) -> Result<()> {
    for first in ends {
        let mut notebook = Notebook::open().await?;
        submitted(&mut notebook, prelude).await?;
        for rule in rules {
            submitted(&mut notebook, rule).await?;
        }
        println!("== {name}: first {first}");
        for select in std::iter::once(first).chain(ends.iter()) {
            let (rows, other) = read(&mut notebook, select).await?;
            println!("  {select}\n    -> {rows:?} {other:?}");
        }
        println!("  quarantined: {:?}", quarantined(&mut notebook).await?);
    }
    Ok(())
}

const DOMAIN: &str = r#"
(claim (:todo/meta* {text text}) :xyz.todo)
(claim (:todo/title text) :xyz.todo/title)
(claim (:todo/done text) :xyz.todo/done)
(claim (:todo/blocks* entity) :xyz.todo/blocks)
(claim (:todo/stuck text) :xyz.todo/stuck)
(assert (todo:x :todo/title "b"))
(assert (todo:y :todo/title "c"))
(assert (todo:y :todo/blocks* todo:x))
(assert (todo:z :todo/blocks* todo:y))
"#;
const DONE_BY_TITLE: &str = r#"(deduce (?t :todo/done "y") (?t :todo/title "b"))"#;
const SEEN: &str = r#"(deduce (?t :todo/meta* {"seen" "x"}) (?t :todo/title ?k) (unless (?t :todo/done _)))"#;
const CLOSURE: &str = r#"(deduce (?a :todo/blocks* ?c) (?a :todo/blocks* ?b) (?b :todo/blocks* ?c))"#;
const STUCK: &str = r#"(deduce (?t :todo/stuck "y") (?t :todo/blocks* ?u) (?u :todo/done _))"#;

/// M2 plus an unrelated transitive closure on another relation of the domain.
#[dialog_common::test]
async fn probe_m2_with_closure_on_domain_relation() -> Result<()> {
    run(
        "m2+closure",
        DOMAIN,
        &[DONE_BY_TITLE, SEEN, CLOSURE, STUCK],
        &[
            "(select (?t :todo/done ?v))",
            r#"(select (?t :todo/meta* {"seen" ?v}))"#,
            "(select (?t :todo/blocks* ?v))",
            "(select (?t :todo/stuck ?v))",
        ],
    )
    .await
}

const LIST: &str = r#"
(claim (:list/item* {text entity}) :xyz.list.item)
(claim (:todo/title text) :xyz.todo/title)
(claim (:todo/done text) :xyz.todo/done)
(assert (list:todos :list/item* {"b" todo:x}))
(assert (todo:x :todo/title "x"))
(assert (todo:y :todo/title "y"))
"#;

/// A genuine negation cycle through the any node.
#[dialog_common::test]
async fn probe_cycle_through_any_node() -> Result<()> {
    run(
        "any",
        LIST,
        &[
            r#"(deduce (?t :todo/done "y") (?l :list/item* {"b" ?t}))"#,
            r#"(deduce (list:todos :list/item* {?x ?t}) (?t :todo/title ?x) (unless (?t :todo/done _)))"#,
        ],
        &[
            "(select (?t :todo/done ?v))",
            r#"(select (?l :list/item* {"b" ?t}))"#,
            r#"(select (?l :list/item* {"x" ?t}))"#,
            "(select (?l :list/item* {?k ?t}))",
        ],
    )
    .await
}

/// A genuine negation cycle through a named relation of the domain and an entry.
#[dialog_common::test]
async fn probe_cycle_through_named_relation() -> Result<()> {
    run(
        "named",
        DOMAIN,
        &[
            r#"(deduce (?t :todo/done "y") (?t :todo/meta* {"seen" _}))"#,
            SEEN,
        ],
        &[
            "(select (?t :todo/done ?v))",
            r#"(select (?t :todo/meta* {"seen" ?v}))"#,
            "(select (?t :todo/meta* {?k ?v}))",
        ],
    )
    .await
}

/// A genuine cycle through a variable-key read.
#[dialog_common::test]
async fn probe_cycle_through_variable_key_read() -> Result<()> {
    run(
        "varread",
        LIST,
        &[
            r#"(deduce (?t :todo/done "y") (?l :list/item* {?k ?t}))"#,
            r#"(deduce (list:todos :list/item* {"c" ?t}) (?t :todo/title ?x) (unless (?t :todo/done _)))"#,
        ],
        &[
            "(select (?t :todo/done ?v))",
            r#"(select (?l :list/item* {"c" ?t}))"#,
            "(select (?l :list/item* {?k ?t}))",
        ],
    )
    .await
}

/// Minimal: a transitive closure on a named relation of a domain some rule
/// concludes entries of.
#[dialog_common::test]
async fn probe_closure_minimal() -> Result<()> {
    run(
        "closure-min",
        DOMAIN,
        &[r#"(deduce (?t :todo/meta* {"seen" "x"}) (?t :todo/title ?k))"#, CLOSURE],
        &["(select (?t :todo/blocks* ?v))"],
    )
    .await?;
    run("closure-alone", DOMAIN, &[CLOSURE], &["(select (?t :todo/blocks* ?v))"]).await
}

const TAGS: &str = r#"
(claim (:todo/meta* {text text}) :xyz.todo)
(claim (:todo/title text) :xyz.todo/title)
(claim (:todo/done text) :xyz.todo/done)
(claim (:todo/tag* text) :xyz.todo/tag)
(claim (:todo/parent entity) :xyz.todo/parent)
(claim (:todo/stuck text) :xyz.todo/stuck)
(claim (:todo/hot text) :xyz.todo/hot)
(assert (todo:x :todo/title "b"))
(assert (todo:y :todo/title "c"))
(assert (todo:y :todo/parent todo:p))
(assert (todo:p :todo/tag* "urgent"))
"#;

/// M2 beside a recursion on another relation of the domain that a third
/// rule reads as an entry of the collection.
#[dialog_common::test]
async fn probe_fold_by_unrelated_recursion() -> Result<()> {
    run(
        "fold",
        TAGS,
        &[
            DONE_BY_TITLE,
            SEEN,
            r#"(deduce (?a :todo/tag* ?v) (?a :todo/parent ?p) (?p :todo/tag* ?v))"#,
            r#"(deduce (?t :todo/stuck "y") (?t :todo/meta* {"tag" "urgent"}))"#,
            r#"(deduce (?t :todo/hot "y") (?t :todo/tag* "urgent") (?t :todo/stuck "y"))"#,
        ],
        &[
            "(select (?t :todo/done ?v))",
            r#"(select (?t :todo/meta* {"seen" ?v}))"#,
            "(select (?t :todo/stuck ?v))",
            "(select (?t :todo/hot ?v))",
        ],
    )
    .await
}

/// M2, a rule of the collection concluding the entry under "tag", and a
/// recursion on the relation `xyz.todo/tag` itself.
#[dialog_common::test]
async fn probe_fold_by_recursion_on_concluded_entry() -> Result<()> {
    run(
        "fold2",
        TAGS,
        &[
            DONE_BY_TITLE,
            SEEN,
            r#"(deduce (?t :todo/meta* {"tag" "seen"}) (?t :todo/meta* {"seen" _}))"#,
            r#"(deduce (?a :todo/tag* ?v) (?a :todo/parent ?p) (?p :todo/tag* ?v))"#,
            r#"(deduce (?t :todo/hot "y") (?t :todo/tag* "urgent") (?t :todo/meta* {"seen" _}))"#,
        ],
        &[
            "(select (?t :todo/done ?v))",
            r#"(select (?t :todo/meta* {"seen" ?v}))"#,
            "(select (?t :todo/hot ?v))",
            "(select (?t :todo/tag* ?v))",
        ],
    )
    .await
}
