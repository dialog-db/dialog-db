//! Reviewer probes (rvD), round 2. Not part of the branch: each prints
//! what the system does.

#![allow(deprecated, dead_code, unused)]

use anyhow::Result;
use dialog_notation::{Analyzer, Error, check};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

fn refusals(text: &str) -> Vec<Error> {
    let mut analyzer = Analyzer::new()
        .unwrap()
        .with_policies(dialog_html::policies());
    let checked = check(&mut analyzer, text);
    checked
        .refusals()
        .filter_map(|said| said.refusal.clone())
        .collect()
}

async fn say(notebook: &mut Notebook, label: &str, text: &str) {
    let result = notebook.submit(text).await;
    match result {
        Ok((rows, said)) => println!(
            "PROBE {label}: OK rows={rows:?} said={:?}",
            said.iter().map(|d| d.message.clone()).collect::<Vec<_>>()
        ),
        Err(error) => println!("PROBE {label}: ERR {error:#}"),
    }
}

/// Q1: a list pattern over a set.
#[dialog_common::test]
async fn rvd_set_against_list_patterns() -> Result<()> {
    let mut nb = Notebook::open().await?;
    say(&mut nb, "set.claims", "(claim (:p/s any) :demo.p/s)").await;
    say(&mut nb, "set.assert", "(assert (p:1 :p/s #{3 1})) (assert (p:2 :p/s [1 3]))").await;
    say(&mut nb, "set.var", "(select (?e :p/s ?v))").await;
    say(&mut nb, "set.list-pattern", "(select (?e :p/s [?a ?b]))").await;
    say(&mut nb, "set.list-literal", "(select (?e :p/s [1 3]))").await;
    say(&mut nb, "set.set-literal", "(select (?e :p/s #{1 3}))").await;
    say(&mut nb, "set.list-run", "(select (?e :p/s [?a ... ?rest]))").await;
    // distinct result taken apart by a list pattern in a concept.
    say(
        &mut nb,
        "set.distinct-claims",
        "(claim (:b/name text) :demo.b/name) (claim (:b/score* natural) :demo.b/score)
         (claim (:b/pair {:a any :b any}) :demo.b/pair)
         (assert (b:1 :b/name \"x\")) (assert (b:1 :b/score* 1)) (assert (b:1 :b/score* 3))
         (concept (?b :b/pair {:a ?a :b ?c}) (?b :b/name _) (?b :b/score* (distinct ?s)) (?s = [?a ?c]))",
    )
    .await;
    say(&mut nb, "set.distinct-as-list", "(select (?b :b/pair ?v))").await;
    Ok(())
}

/// R39, explicit subject versus subjectless, read back.
#[dialog_common::test]
async fn rvd_r39_readback() -> Result<()> {
    for (label, text) in [
        ("explicit", "(claim (:x/p text) :dialog.layer/p) (assert (e:1 :x/p \"v\"))"),
        ("subjectless", "(claim (:x/p text) :dialog.layer/p) (:x/p \"v\")"),
        ("rule-type", "(claim (:x/t text) :dialog.rule/note) (:x/t \"v\")"),
    ] {
        let mut nb = Notebook::open().await?;
        say(&mut nb, &format!("r39 {label}"), text).await;
        say(&mut nb, &format!("r39 {label} read"), "(select (?e :x/p ?v))").await;
        say(&mut nb, &format!("r39 {label} read-t"), "(select (?e :x/t ?v))").await;
    }
    Ok(())
}

/// Subjectless head of a deduce with one value each.
#[dialog_common::test]
async fn rvd_subjectless_deduce() -> Result<()> {
    let mut nb = Notebook::open().await?;
    let text = "(claim (:n/text text) :demo.n/text) (claim (:n/copy text) :demo.n/copy)
                (assert (n:1 :n/text \"a\"))
                (deduce (:n/copy ?t) (n:1 :n/text ?t))";
    println!("PROBE subjectless-deduce-const check: {:?}", refusals(text));
    say(&mut nb, "subjectless.deduce-const", text).await;
    say(&mut nb, "subjectless.deduce-const.read", "(select (?e :n/copy ?u))").await;
    Ok(())
}

const PAGE: &str = r#"
(claim (:app/title text) :demo.app/title)
(claim (:app/page {:html any}) :demo.app/page)
(claim (:board/score* text) :demo.board/score)
(claim (:board/num* natural) :demo.board/num)
(command (:app/open! {:page entity}) :demo.app/open)
(command (:app/say! {:t text}) :demo.app/say)
(command (:app/n! {:n natural}) :demo.app/n)
"#;

/// End to end: what the check accepts, drawn, fired and posted.
#[dialog_common::test]
async fn rvd_send_typing_e2e() -> Result<()> {
    for (label, view) in [
        ("count->text", "(view/html (?p :app/page [:h1 {:onclick (:app/say! {:t ?n})} ?t]) (?p :app/title ?t) (?p :board/score* (count ?n)))"),
        ("count->natural", "(view/html (?p :app/page [:h1 {:onclick (:app/n! {:n ?n})} ?t]) (?p :app/title ?t) (?p :board/score* (count ?n)))"),
        ("max->text", "(view/html (?p :app/page [:h1 {:onclick (:app/say! {:t ?n})} ?t]) (?p :app/title ?t) (?p :board/num* (max ?n)))"),
        ("entity->text", "(view/html (?p :app/page [:h1 {:onclick (:app/say! {:t ?n})} ?t]) (?p :app/title ?t) (?n = x:1))"),
        ("kw->text", "(view/html (?p :app/page [:h1 {:onclick (:app/say! {:t ?n})} ?t]) (?p :app/title ?t) (?n = :foo))"),
        ("kw->natural", "(view/html (?p :app/page [:h1 {:onclick (:app/n! {:n ?n})} ?t]) (?p :app/title ?t) (?n = :foo))"),
        ("floor->natural", "(view/html (?p :app/page [:h1 {:onclick (:app/n! {:n ?n})} ?t]) (?p :app/title ?t) (?p :board/num* (max ?x)) (?x math/floor ?n))"),
    ] {
        println!("PROBE check {label}: {:?}", refusals(&format!("{PAGE}\n{view}")));
        let mut nb = Notebook::open().await?;
        let document = format!(
            "{PAGE}\n(assert (app:main :app/title \"Home\")) (assert (app:main :board/score* \"s\")) (assert (app:main :board/num* 4))\n{view}"
        );
        let submitted = nb.submit(&document).await;
        if let Err(error) = submitted {
            println!("PROBE e2e {label} submit ERR {error:#}");
            continue;
        }
        let mut page = nb
            .page(
                "(select (app:main :app/page {:html ?h}))",
                dialog_html::StringHost::default(),
            )
            .await?;
        nb.frame(&mut page).await?;
        let sent = page
            .html
            .fired(&dialog_html::Fired {
                binding: 0,
                data: Vec::new(),
            })
            .map(|sent| sent.text());
        println!("PROBE e2e {label} sent {sent:?}");
        if let Ok(Ok(text)) = sent {
            say(&mut nb, &format!("e2e {label} post"), &text).await;
        }
    }
    Ok(())
}

/// The chain cycle and select/deduce with a list holding itself.
#[dialog_common::test]
async fn rvd_bound_twice_chain() -> Result<()> {
    let base = "(claim (:app/title text) :demo.app/title) (claim (:app/page {:html any}) :demo.app/page) (claim (:app/c {:v any}) :demo.app/c) (assert (p:1 :app/title \"Home\"))";
    for (label, body, read) in [
        ("plain", "(view/html (?p :app/page [:h1 ?t]) (?p :app/title ?t))", "(select (?p :app/page ?v))"),
        ("chain", "(view/html (?p :app/page ?h) (?p :app/title ?t) (?h = [:h1 ?t]) (?t = ?u) (?u = ?h))", "(select (?p :app/page ?v))"),
        ("chain-concept", "(concept (?p :app/c {:v ?h}) (?p :app/title ?t) (?h = [1 ?t]) (?t = ?u) (?u = ?h))", "(select (?p :app/c ?v))"),
        ("mid", "(view/html (?p :app/page ?h) (?p :app/title ?t) (?h = [:h1 ?t]) (?h = ?u) (?u = ?t))", "(select (?p :app/page ?v))"),
    ] {
        let text = format!("{base}\n{body}");
        println!("PROBE chain check {label}: {:?}", refusals(&text));
        let mut nb = Notebook::open().await?;
        say(&mut nb, &format!("chain {label} apply"), &text).await;
        say(&mut nb, &format!("chain {label} read"), read).await;
    }
    Ok(())
}
