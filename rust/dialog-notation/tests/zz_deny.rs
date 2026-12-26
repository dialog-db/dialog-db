//! Probe for the review of #1925. Prints; run with `--nocapture`.
#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::live::Live;
use std::collections::{BTreeMap, BTreeSet};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = "
    (claim (:m/b* natural) :xyz.m/b)
    (claim (:m/e* {keyword any}) :xyz.m.e)
    (claim (:m/e {keyword any}) :xyz.m.s)
    (claim (:m/f* {keyword any}) :xyz.m.f)
    (claim (:m/l* {position any}) :xyz.m.l)
    (claim (:m/d* any) :xyz.m.e/d)
    (claim (:m/p* any) :xyz.m/p)
    (claim (:o/x* natural) :xyz.o/x)
    (claim (:o/y* natural) :xyz.o/y)
    (claim (:o/z* natural) :xyz.o/z)";

async fn told(notebook: &mut Notebook, text: &str) -> String {
    match notebook.submitted(text).await {
        Ok((rows, said)) => {
            let said: Vec<_> = said.iter().map(|d| d.message.clone()).collect();
            format!("{rows:?} said {said:?}")
        }
        Err(error) => format!("REFUSED {error:#}"),
    }
}

fn who(rows: &[String]) -> BTreeSet<String> {
    rows.iter()
        .filter_map(|row| row.trim_start_matches('(').split(' ').next())
        .map(str::to_string)
        .collect()
}

/// Random writes, each denied read against the entries there are.
#[dialog_common::test]
async fn zz_oracle() -> Result<()> {
    let mut wrong = 0;
    for seed in 0..40u64 {
        let mut state = seed * 7919 + 13;
        let mut next = |of: u64| {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            (state >> 33) % of
        };
        // One claim of the collection a key, or many.
        let the = if seed % 2 == 0 { ":m/e*" } else { ":m/e" };
        let mut notebook = Notebook::open().await?;
        notebook.submitted(CLAIMS).await?;
        notebook
            .submitted(&format!(
                "(deduce (?x :o/x* ?v) (?x :m/b* ?v) (unless (?x {the} {{_ 3}})))
                 (deduce (?x :o/y* ?v) (?x :m/b* ?v) (unless (?x {the} {{:a 3}})))
                 (concept (?x :k/c* {{:v ?v}}) (?x :m/b* ?v) (unless (?x {the} {{_ (text _)}})))"
            ))
            .await?;
        for at in 0..5 {
            notebook.submitted(&format!("(assert (c:{at} :m/b* 1))")).await?;
        }
        let deny = format!("(select (?x :o/x* _))");
        let live_query = notebook.select("(select (?x :k/c* {:v ?v}))")?;
        let mut live = Live::new(notebook.branch.clone()).standing(&live_query)?;
        for step in 0..14 {
            let (c, k) = (next(5), ["a", "b", "zz"][next(3) as usize]);
            let v = if seed % 2 == 0 { ["3", "4", "\"t\""] } else { ["3", "4", "5"] }[next(3) as usize];
            let verb = ["assert", "assert", "retract"][next(3) as usize];
            let write = format!("({verb} (c:{c} {the} {{:{k} {v}}}))");
            let wrote = notebook.submitted(&write).await;
            if let Err(error) = &wrote {
                println!("YD seed {seed} step {step} {write}: {error:#}");
                continue;
            }
            // What there is, by the read of every entry.
            let (rows, _) = notebook.submitted(&format!("(select (?x {the} {{?k ?v}}))")).await?;
            let mut held: BTreeMap<String, Vec<(String, String)>> = BTreeMap::new();
            for row in &rows {
                let x = row.trim_start_matches('(').split(' ').next().unwrap_or("").to_string();
                let body = row.split('{').nth(1).unwrap_or("").trim_end_matches("})").to_string();
                let (k, v) = body.split_once(' ').unwrap_or(("", ""));
                held.entry(x).or_default().push((k.trim_matches('"').to_string(), v.to_string()));
            }
            let want = |deny: &dyn Fn(&(String, String)) -> bool| -> BTreeSet<String> {
                (0..5)
                    .map(|c| format!("c:{c}"))
                    .filter(|c| !held.get(c).is_some_and(|held| held.iter().any(deny)))
                    .collect()
            };
            let any3 = want(&|(_, v)| v == "3");
            let a3 = want(&|(k, v)| k.trim_start_matches(':') == "a" && v == "3");
            let text = want(&|(_, v)| v.starts_with('"'));
            let none = want(&|_| true);
            for (query, want) in [
                (deny.clone(), &any3),
                (format!("(select (?x :m/b* _) (unless (?x {the} {{_ 3}})))"), &any3),
                (format!("(select (?x :m/b* _) (unless (?x {the} {{:a 3}})))"), &a3),
                ("(select (?x :o/y* _))".into(), &a3),
                ("(select (?x :k/c* {:v ?v}))".into(), &text),
                (format!("(select (?x :m/b* _) (unless (?x {the} {{_ _}})))"), &none),
            ] {
                let (rows, _) = notebook.submitted(&query).await?;
                if who(&rows) != *want {
                    wrong += 1;
                    println!("YD WRONG seed {seed} step {step} after {write}: {query} gives {:?} want {want:?}; held {held:?}", who(&rows));
                }
            }
            let polled = live.poll(&notebook.operator).await;
            let fresh = {
                let mut again = Live::new(notebook.branch.clone()).standing(&live_query)?;
                again.poll(&notebook.operator).await?
            };
            if let Ok(Some(polled)) = &polled {
                let say = |rows: &Vec<dialog_notation::Syntax>| {
                    let mut said: Vec<_> = rows.iter().map(ToString::to_string).collect();
                    said.sort();
                    said
                };
                if say(polled) != say(&fresh.unwrap_or_default()) {
                    wrong += 1;
                    println!("YD WRONG live seed {seed} step {step} after {write}: {polled:?}");
                }
            } else if let Err(error) = polled {
                println!("YD live: {error:?}");
            }
        }
    }
    println!("YD oracle: {wrong} wrong");
    Ok(())
}

/// Cycles through the absence, each alone and through a second rule.
#[dialog_common::test]
async fn zz_cycles() -> Result<()> {
    for (name, rules) in [
        ("self, its key", "(deduce (?x :m/e* {:d ?v}) (?x :m/b* ?v) (unless (?x :m/e* {:d 3})))"),
        ("self, any key", "(deduce (?x :m/e* {:d ?v}) (?x :m/b* ?v) (unless (?x :m/e* {_ 3})))"),
        ("self, any key any value", "(deduce (?x :m/e* {:d ?v}) (?x :m/b* ?v) (unless (?x :m/e* {_ _})))"),
        ("self, another key", "(deduce (?x :m/e* {:d ?v}) (?x :m/b* ?v) (unless (?x :m/e* {:q 3})))"),
        ("self, by the relation", "(deduce (?x :m/e* {:d ?v}) (?x :m/b* ?v) (unless (?x :m/d* 3)))"),
        ("relation concluded, entry denied", "(deduce (?x :m/d* ?v) (?x :m/b* ?v) (unless (?x :m/e* {:d 3})))"),
        ("relation concluded, any denied", "(deduce (?x :m/d* ?v) (?x :m/b* ?v) (unless (?x :m/e* {_ 3})))"),
        ("relation alone", "(deduce (?x :m/p* ?v) (?x :m/b* ?v) (unless (?x :m/p* 3)))"),
        ("key bound, its key denied", "(deduce (?x :m/e* {?k ?v}) (?x :m/f* {?k ?v}) (unless (?x :m/e* {:q 3})))"),
        ("key bound, any denied", "(deduce (?x :m/e* {?k ?v}) (?x :m/f* {?k ?v}) (unless (?x :m/e* {_ 3})))"),
        ("other subject", "(deduce (?x :m/e* {:d ?v}) (?x :m/b* ?v) (unless (_ :m/e* {_ 3})))"),
        ("any relation denied", "(deduce (?x :m/e* {:d ?v}) (?x :m/b* ?v) (unless (?x _ 3)))"),
        ("two rules, entries", "(deduce (?x :m/e* {:d ?v}) (?x :m/b* ?v) (unless (?x :m/f* {:g _}))) (deduce (?x :m/f* {:g ?v}) (?x :m/e* {:d ?v}))"),
        ("two rules, any key", "(deduce (?x :m/e* {:d ?v}) (?x :m/b* ?v) (unless (?x :m/f* {_ _}))) (deduce (?x :m/f* {:g ?v}) (?x :m/e* {_ ?v}))"),
        ("two rules, no cycle", "(deduce (?x :m/e* {:d ?v}) (?x :m/b* ?v) (unless (?x :m/f* {:g _}))) (deduce (?x :m/f* {:h ?v}) (?x :m/e* {:d ?v}))"),
        ("through a concept", "(concept (?x :k/has* {:v ?v}) (?x :m/e* {_ ?v})) (deduce (?x :m/e* {:d ?v}) (?x :m/b* ?v) (unless (?x :k/has* {:v 3})))"),
        ("list, any place", "(deduce (?x :m/p* ?v) (?x :m/b* ?v) (unless (?x :m/l* {_ 3})))"),
    ] {
        let mut notebook = Notebook::open().await?;
        notebook.submitted(CLAIMS).await?;
        let installed = told(&mut notebook, rules).await;
        println!("YC {name} | install: {installed}");
        notebook
            .submitted("(assert (c:1 :m/b* 1)) (assert (c:2 :m/b* 2)) (assert (c:2 :m/e* {:q 3})) (assert (c:3 :m/f* {:r 7})) (assert (c:4 :m/b* 3))")
            .await?;
        for read in ["(select (?x :m/e* {?k ?v}))", "(select (?x :m/e* {:d ?v}))", "(select (?x :m/d* ?v))", "(select (?x :m/p* ?v))"] {
            println!("YC {name} | {read} | {}", told(&mut notebook, read).await);
        }
    }
    Ok(())
}

/// An effect wakes by an entry's coming and going as by a relation's.
#[dialog_common::test]
async fn zz_effects() -> Result<()> {
    for (name, unless, write) in [
        ("relation", "(?x :m/p* 3)", "(c:1 :m/p* 3)"),
        ("entry", "(?x :m/e* {:a 3})", "(c:1 :m/e* {:a 3})"),
        ("any entry", "(?x :m/e* {_ 3})", "(c:1 :m/e* {:a 3})"),
    ] {
        for rule in [
            format!("(effect (?x :m/b* ?v) (unless {unless}) (assert (?x :o/x* ?v)))"),
            format!("(induce {{:when #{{(?x :m/b* ?v) (unless {unless})}} :assert #{{(?x :o/x* ?v)}}}})"),
            format!("(effect (?x :m/b* ?v) (unless {unless}) (assert {write}) (assert (?x :o/x* ?v)))"),
        ] {
            let mut notebook = Notebook::open().await?;
            notebook.submitted(CLAIMS).await?;
            println!("YE {name} | {rule} | install {}", told(&mut notebook, &rule).await);
            for write in [
                format!("(assert {write})"),
                "(assert (c:1 :m/b* 1))".to_string(),
                format!("(retract {write})"),
                "(assert (c:2 :m/b* 2))".to_string(),
                format!("(assert {write}) (assert (c:1 :m/b* 5))"),
                format!("(retract {write}) (assert (c:1 :m/b* 6))"),
            ] {
                let wrote = told(&mut notebook, &write).await;
                let held = told(&mut notebook, "(select (?x :o/x* ?v))").await;
                println!("YE {name} | {write} | {wrote} | {held}");
            }
        }
    }
    Ok(())
}
