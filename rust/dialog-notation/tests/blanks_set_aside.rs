//! What a `count` counts where the rule reads other members with a blank
//! (#1716), under the meaning that sets a blank aside: a row is one
//! assignment of the variables the rule names more than once.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::live::{Live, Standing};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMED: &str = r#"
    (claim (:z/item* entity) :app.z/item)
    (claim (:z/a* text) :app.z/a)
    (claim (:z/b* text) :app.z/b)
    (claim (:z/tag* text) :app.z/tag)
    (claim (:z/log {text entity}) :app.z.log)"#;

const FACTS: &str = r#"
    (assert (page:1 :z/item* m:1)) (assert (page:1 :z/item* m:2)) (assert (page:1 :z/item* m:3))
    (assert (page:1 :z/a* "x1")) (assert (page:1 :z/a* "x2"))
    (assert (page:1 :z/b* "x1")) (assert (page:1 :z/b* "x2"))
    (assert (page:1 :z/log {"a" m:1})) (assert (page:1 :z/log {"b" m:1}))
    (assert (page:1 :z/log {"c" m:2}))
    (assert (m:1 :z/tag* "t1")) (assert (m:1 :z/tag* "t2"))
    (assert (m:1 :z/tag* "t3")) (assert (m:1 :z/tag* "t4"))
    (assert (m:2 :z/tag* "t1"))"#;

/// The fold, the premises beside it, and what it counts.
const CASES: &[(&str, &[&str], u32)] = &[
    ("(count ?m)", &["(?p :z/item* ?m)"], 3),
    ("(count ?m)", &["(?p :z/item* ?m)", "(?p :z/a* _)"], 3),
    ("(count ?m)", &["(?p :z/item* ?m)", "(?p :z/a* ?x)"], 3),
    (
        "(count ?m)",
        &["(?p :z/item* ?m)", "(?p :z/a* _)", "(?p :z/b* _)"],
        3,
    ),
    ("(count ?m)", &["(?p :z/item* ?m)", "(?p :z/item* ?m)"], 3),
    ("(count ?m)", &["(?p :z/log {?k ?m})"], 2),
    ("(count ?m with: ?k)", &["(?p :z/log {?k ?m})"], 3),
    ("(count ?m)", &["(?p :z/item* ?m)", "(?m :z/tag* ?t)"], 2),
    (
        "(count ?m with: ?t)",
        &["(?p :z/item* ?m)", "(?m :z/tag* ?t)"],
        5,
    ),
    ("(count ?m)", &["(?p :z/log {?k ?m})", "(?m :z/tag* ?t)"], 2),
    (
        "(count ?m with: ?k)",
        &["(?p :z/log {?k ?m})", "(?m :z/tag* ?t)"],
        3,
    ),
    (
        "(count ?m)",
        &["(?p :z/log {?k ?m})", "(?p :z/item* ?i)"],
        2,
    ),
    (
        "(count ?m with: ?k)",
        &["(?p :z/log {?k ?m})", "(?p :z/item* ?i)"],
        3,
    ),
];

fn orders(premises: &[&str]) -> Vec<Vec<String>> {
    if premises.is_empty() {
        return vec![Vec::new()];
    }
    let mut all = Vec::new();
    for at in 0..premises.len() {
        let mut rest = premises.to_vec();
        let first = rest.remove(at);
        for mut order in orders(&rest) {
            order.insert(0, first.to_string());
            all.push(order);
        }
    }
    all
}

/// Each case in every order, a relation of its own for each.
fn rules() -> Vec<(String, String, u32)> {
    let mut rules = Vec::new();
    for (fold, premises, counts) in CASES {
        for order in orders(premises) {
            let name = format!("n{}", rules.len());
            let body = order.join(" ");
            rules.push((
                format!(
                    "(claim (:z/{name} natural) :app.z/{name}) (deduce (?p :z/{name} {fold}) {body})"
                ),
                format!("(select (page:1 :z/{name} ?n))"),
                *counts,
            ));
        }
    }
    rules
}

async fn stood<E: dialog_notation::live::Reader>(
    standing: &mut Standing,
    env: &E,
    held: &mut Vec<String>,
) -> Result<()> {
    if let Some(answers) = standing.poll(env).await? {
        *held = answers.iter().map(ToString::to_string).collect();
    }
    Ok(())
}

/// The tables of #1716, the premises in every order, asked anew and live,
/// before and after a peer's further value in each relation read by a blank.
#[dialog_common::test]
async fn it_counts_the_same_whatever_a_blank_reads() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMED).await?;
    let rules = rules();
    for (rule, _, _) in &rules {
        notebook.submit(rule).await?;
    }
    let mut standing = Vec::new();
    for (_, select, _) in &rules {
        let query = notebook.select(select)?;
        standing.push((
            Live::new(notebook.branch.clone()).standing(&query)?,
            Vec::new(),
        ));
    }
    let mut wrong = Vec::new();
    for facts in [
        FACTS,
        r#"(assert (page:1 :z/a* "x3")) (assert (page:1 :z/b* "x3")) (assert (m:2 :z/tag* "t9")) (retract (m:1 :z/tag* "t4"))"#,
        r#"(retract (page:1 :z/a* "x1")) (retract (page:1 :z/b* "x2"))"#,
    ] {
        notebook.submit(facts).await?;
        for ((rule, select, counts), (standing, held)) in rules.iter().zip(&mut standing) {
            stood(standing, &notebook.operator, held).await?;
            let (anew, _) = notebook.submit(select).await?;
            if &anew != held {
                wrong.push(format!("live {held:?}, anew {anew:?}: {rule}"));
            }
            let said = anew.join(" ");
            if !said.contains(&format!(" {counts}")) {
                wrong.push(format!("{said}, for {counts}: {rule}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}
