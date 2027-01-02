//! What a `count` in a rule counts (#1716): each value of what it names, once
//! for everything else the head names. Whatever else the rule reads, by a blank or
//! by a variable several premises share, says whether they are counted and
//! never how often.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::live::{Live, Reader, Standing};
use dialog_repository::Download;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMED: &str = r#"
    (concept :z/item :the app.z/item :as entity)
    (concept :z/a :the app.z/a :as text)
    (concept :z/b :the app.z/b :as text)
    (concept :z/tag :the app.z/tag :as text)
    (concept :z/shared :the app.z/shared :as entity)
    (concept :z/friend :the app.z/friend :as text)
    (concept :z/log :the app.z.log :as {text entity})"#;

/// `page:1` holds three items, two of one item in its log, and two of each
/// other thing. One of each two is written where `LAYER` says.
const FACTS: &str = r#"
    (assert (page:1 :z/item* m:1)) (assert (page:1 :z/item* m:2 LAYER))
    (assert (page:1 :z/item* m:3))
    (assert (page:1 :z/a* "x1")) (assert (page:1 :z/a* "x2" LAYER))
    (assert (page:1 :z/b* "x1")) (assert (page:1 :z/b* "x2" LAYER))
    (assert (page:1 :z/log {"a" m:1})) (assert (page:1 :z/log {"b" m:1} LAYER))
    (assert (page:1 :z/log {"c" m:2}))
    (assert (m:1 :z/tag* "t1")) (assert (m:1 :z/tag* "t2" LAYER))
    (assert (m:1 :z/tag* "t3")) (assert (m:1 :z/tag* "t4"))
    (assert (m:2 :z/tag* "t1"))
    (assert (page:1 :z/shared* w:1)) (assert (page:1 :z/shared* w:2 LAYER))
    (assert (w:1 :z/friend* "f1")) (assert (w:1 :z/friend* "f2"))
    (assert (w:2 :z/friend* "f1"))"#;

/// What is written after, none of which any count is of: a further value of
/// each relation, then one taken back.
const AFTER: [&str; 2] = [
    r#"(assert (page:1 :z/a* "x3" LAYER)) (assert (page:1 :z/b* "x3"))
       (assert (m:2 :z/tag* "t9")) (retract (m:1 :z/tag* "t4"))
       (assert (page:1 :z/shared* w:3 LAYER)) (assert (w:3 :z/friend* "f1"))
       (assert (page:1 :z/log {"d" m:2} LAYER))"#,
    r#"(retract (page:1 :z/a* "x1")) (retract (page:1 :z/b* "x1"))
       (retract (page:1 :z/shared* w:1)) (retract (page:1 :z/log {"a" m:1}))"#,
];

const ITEMS: &str = "(?p :z/item* ?m)";

/// The premises, and how many `?m` they hold for.
const CASES: &[(&[&str], u32)] = &[
    (&[ITEMS], 3),
    (&[ITEMS, "(?p :z/a* _)"], 3),
    (&[ITEMS, "(?p :z/a* ?x)"], 3),
    (&[ITEMS, "(?p :z/a* _)", "(?p :z/b* _)"], 3),
    (&[ITEMS, "(?p :z/a* ?x)", "(?p :z/b* ?x)"], 3),
    (&[ITEMS, ITEMS], 3),
    (&[ITEMS, "(?p :z/shared* _)"], 3),
    (&[ITEMS, "(?p :z/shared* ?w)", "(?w :z/friend* _)"], 3),
    (&[ITEMS, "(?m :z/tag* ?t)"], 2),
    (&["(?p :z/log {?k ?m})"], 2),
    (&["(?p :z/log {?k ?m})", "(?m :z/tag* ?t)"], 2),
    (&["(?p :z/log {?k ?m})", "(?p :z/item* ?i)"], 2),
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

/// A select that is asked anew and stands, beside what it answered last.
struct Asked {
    of: String,
    select: String,
    standing: Standing,
    held: Vec<String>,
}

impl Asked {
    fn new(notebook: &mut Notebook, of: &str, select: String) -> Result<Self> {
        let query = notebook.select(&select)?;
        Ok(Self {
            of: of.to_string(),
            standing: Live::new(notebook.branch.clone()).standing(&query)?,
            select,
            held: Vec::new(),
        })
    }

    async fn poll<E: Reader>(&mut self, env: &E) -> Result<()> {
        if let Some(answers) = self.standing.poll(env).await? {
            self.held = answers.iter().map(ToString::to_string).collect();
            self.held.sort();
        }
        Ok(())
    }
}

/// Every rule of [`CASES`], with its premises in every order, counts what the
/// head names, asked anew and live, in one layer and with facts in a second,
/// and goes on doing so as further values are written and taken back.
#[dialog_common::test]
async fn it_counts_what_the_head_names_whatever_else_is_read() -> Result<()> {
    for layer in ["", ":in :session"] {
        let read = |premise: &str| match layer {
            "" => premise.to_string(),
            _ => premise.replacen(")", " :in _)", 1),
        };
        let mut notebook = Notebook::open().await?;
        notebook.submit(CLAIMED).await?;
        let mut asked = Vec::new();
        // What says which pages there are, whatever is counted.
        let named = read("(?p :z/item* _)");
        for (premises, counts) in CASES {
            for order in orders(premises) {
                let name = format!("n{}", asked.len());
                let body: Vec<String> = order.iter().map(|premise| read(premise)).collect();
                let body = body.join(" ");
                let rule = format!("(rule (deduce (?p :z/{name} (count ?m))) {named} {body})");
                notebook
                    .submit(&format!(
                        "(concept :z/{name} :the app.z/{name} :as natural) {rule}"
                    ))
                    .await?;
                let select = format!("(select (page:1 :z/{name} ?n))");
                asked.push((Asked::new(&mut notebook, &rule, select)?, *counts));
            }
        }
        let mut wrong = Vec::new();
        for facts in [FACTS, AFTER[0], AFTER[1]] {
            notebook.submit(&facts.replace("LAYER", layer)).await?;
            for (asked, counts) in &mut asked {
                asked.poll(&notebook.operator).await?;
                let (anew, _) = notebook.submit(&asked.select).await?;
                if anew != asked.held {
                    wrong.push(format!(
                        "live {:?}, anew {anew:?}: {}",
                        asked.held, asked.of
                    ));
                }
                let [said] = &anew[..] else {
                    wrong.push(format!("{anew:?}: {}", asked.of));
                    continue;
                };
                if !said.contains(&format!(" {counts}")) {
                    wrong.push(format!("{said}, for {counts}: {}", asked.of));
                }
            }
        }
        assert!(wrong.is_empty(), "{layer:?}\n{}", wrong.join("\n"));
    }
    Ok(())
}

/// Each of two counts in the heads of one rule counts what it names alone: the
/// items that have a tag, and the tags they have.
#[dialog_common::test]
async fn it_counts_each_of_two_in_the_heads_of_one_rule() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMED).await?;
    let mut asked = Vec::new();
    let premises = [ITEMS, "(?m :z/tag* ?t)", "(?p :z/shared* _)"];
    for (at, order) in orders(&premises).into_iter().enumerate() {
        for (to, folds) in [["(count ?m)", "(count ?t)"], ["(count ?t)", "(count ?m)"]]
            .iter()
            .enumerate()
        {
            let names = [format!("x{at}{to}"), format!("y{at}{to}")];
            let heads: Vec<String> = names
                .iter()
                .zip(folds)
                .map(|(name, fold)| format!("(?p :z/{name} {fold})"))
                .collect();
            let rule = format!(
                "(deduce {{:when #{{{}}} :assert #{{{}}}}})",
                order.join(" "),
                heads.join(" ")
            );
            let claims = names.each_ref();
            let claims =
                claims.map(|name| format!("(concept :z/{name} :the app.z/{name} :as natural)"));
            notebook
                .submit(&format!("{} {rule}", claims.join(" ")))
                .await?;
            for (name, fold) in names.into_iter().zip(folds) {
                let select = format!("(select (page:1 :z/{name} ?n))");
                let count = if *fold == "(count ?m)" { 2 } else { 4 };
                asked.push((Asked::new(&mut notebook, &rule, select)?, count));
            }
        }
    }
    let mut wrong = Vec::new();
    // `m:1` has four tags and `m:2` one of them; then three, and two of which one
    // is new.
    for facts in [FACTS, AFTER[0], AFTER[1]] {
        notebook.submit(&facts.replace("LAYER", "")).await?;
        for (asked, counts) in &mut asked {
            asked.poll(&notebook.operator).await?;
            let (anew, _) = notebook.submit(&asked.select).await?;
            if anew != asked.held || !anew.join("").contains(&format!(" {counts}")) {
                wrong.push(format!(
                    "live {:?}, anew {anew:?}, for {counts}: {}",
                    asked.held, asked.of
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// A claim two replicas each wrote, merged, is one: a `count` takes it once,
/// asked anew and live, on both replicas and whichever pulls first. The
/// notation writes no `sum` and no `avg` in a rule; a [`Fold`] of them is held
/// to the same in `it_folds_a_claim_two_replicas_wrote_once` of
/// `dialog-repository`.
///
/// [`Fold`]: dialog_query::Fold
#[dialog_common::test]
async fn it_counts_a_claim_two_replicas_wrote_once() -> Result<()> {
    const SELECT: &str = "(select (firm:1 :s/{} ?n))";
    let claims = r#"
        (concept :s/works :the app.s/works :as entity) (concept :s/pay :the app.s/pay :as natural)
        (concept :s/count :the app.s/count :as natural) (concept :s/pays :the app.s/pays :as natural)
        (concept :s/paid :the app.s/paid :as natural) (concept :s/heads :the app.s/heads :as natural)
        (rule (deduce (?f :s/count (count ?w))) (?f :s/works* _) (?f :s/works* ?w))
        (rule (deduce (?f :s/pays (count ?p))) (?f :s/works* _) (?f :s/works* ?w) (?w :s/pay ?p))
        (deduce {:when #{(?f :s/works* _) (?f :s/works* ?w) (?w :s/pay ?p)}
                 :assert #{(?f :s/paid (count ?p)) (?f :s/heads (count ?w))}})"#;
    let both = "(assert (firm:1 :s/works* w:1)) (assert (w:1 :s/pay 10))
                (assert (firm:1 :s/works* w:2)) (assert (w:2 :s/pay 40))";
    // `w:3` is paid what `w:1` is.
    let mine = "(assert (firm:1 :s/works* w:3)) (assert (w:3 :s/pay 10))";
    let expected = [("count", 3), ("pays", 2), ("paid", 2), ("heads", 3)];
    let mut wrong = Vec::new();
    for swapped in [false, true] {
        let (mut one, mut other) = Notebook::open_two().await?;
        one.submit(claims).await?;
        other.submit(claims).await?;
        let mut asked = Vec::new();
        for (name, _) in expected {
            let select = SELECT.replace("{}", name);
            let mut kept = Asked::new(&mut one, name, select)?;
            kept.poll(&one.operator).await?;
            asked.push(kept);
        }
        one.submit(both).await?;
        one.submit(mine).await?;
        other.submit(both).await?;
        for kept in &mut asked {
            kept.poll(&one.operator).await?;
        }
        if swapped {
            pull(&other, &one).await?;
            pull(&one, &other).await?;
        } else {
            pull(&one, &other).await?;
            pull(&other, &one).await?;
        }
        for (kept, (name, value)) in asked.iter_mut().zip(expected) {
            kept.poll(&one.operator).await?;
            let (here, _) = one.submit(&kept.select).await?;
            let (there, _) = other.submit(&kept.select).await?;
            let right = here.join("").contains(&format!(" {value}"));
            if here != kept.held || here != there || !right {
                wrong.push(format!(
                    "{name}, for {value}: anew {here:?}, live {:?}, on the other {there:?}",
                    kept.held
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// `into` pulls what `from` committed, as a peer's.
async fn pull(into: &Notebook, from: &Notebook) -> Result<()> {
    let upstream = into.branch.set_upstream(&from.branch);
    upstream.perform(&into.operator).await?;
    let pull = into.branch.pull(Download::MinimalRanges);
    pull.perform(&into.operator).await?;
    Ok(())
}
