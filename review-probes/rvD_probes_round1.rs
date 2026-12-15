//! Reviewer probes (rvD). Not part of the branch: each prints what the
//! system does, and asserts nothing so every probe runs.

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
        Ok((rows, said)) => println!("PROBE {label}: OK rows={rows:?} said={:?}", said.iter().map(|d| d.message.clone()).collect::<Vec<_>>()),
        Err(error) => println!("PROBE {label}: ERR {error:#} / {:?}", error.downcast_ref::<Error>()),
    }
}

/// Q1: a list pattern over a set, and a set literal compared with a list.
#[dialog_common::test]
async fn rvd_set_against_list_patterns() -> Result<()> {
    let mut nb = Notebook::open().await?;
    say(&mut nb, "set.claims", "(claim (:p/s any) :demo.p/s) (claim (:p/l [natural]) :demo.p/l)").await;
    say(&mut nb, "set.assert", "(assert (p:1 :p/s #{3 1})) (assert (p:2 :p/s [1 3]))").await;
    say(&mut nb, "set.list-pattern", "(select (?e :p/s [?a ?b]))").await;
    say(&mut nb, "set.list-literal", "(select (?e :p/s [1 3]))").await;
    say(&mut nb, "set.set-literal", "(select (?e :p/s #{1 3}))").await;
    say(&mut nb, "set.var", "(select (?e :p/s ?v))").await;
    // A list-typed claim given a set.
    say(&mut nb, "set.into-list-claim", "(assert (p:3 :p/l #{5 2}))").await;
    say(&mut nb, "set.read-list-claim", "(select (?e :p/l ?v))").await;
    say(&mut nb, "set.read-list-claim-pattern", "(select (?e :p/l [?a ?b]))").await;
    // distinct result read by a list pattern in a concept.
    say(
        &mut nb,
        "set.distinct-claims",
        "(claim (:b/name text) :demo.b/name) (claim (:b/score* natural) :demo.b/score)
         (assert (b:1 :b/name \"x\")) (assert (b:1 :b/score* 1)) (assert (b:1 :b/score* 3))
         (claim (:b/pair {:a natural :b natural}) :demo.b/pair)
         (concept (?b :b/pair {:a ?a :b ?c}) (?b :b/name _) (?b :b/score* (distinct ?s)) (?s = [?a ?c]))",
    )
    .await;
    say(&mut nb, "set.distinct-as-list", "(select (?b :b/pair ?v))").await;
    Ok(())
}

/// Q2: R39 through the subjectless path, and through command.
#[dialog_common::test]
async fn rvd_subjectless_into_dialog() -> Result<()> {
    for text in [
        "(claim (:x/p text) :dialog.layer/p) (:x/p \"v\")",
        "(claim (:x/p text) :dialog.layer/p) (assert (:x/p \"v\"))",
        "(claim (:x/p text) :dialog.rule/p) (claim (:x/q text) :demo.x/q) (assert (:x/p ?t) (?e :x/q ?t))",
        "(command (:x/go! {:n text}) :dialog.layer/go) (:x/go! {:n \"a\"})",
        "(claim (:x/p text :in :channel) :dialog.layer/p) (:x/p \"v\")",
    ] {
        println!("PROBE r39 check {text}: {:?}", refusals(text));
        let mut nb = Notebook::open().await?;
        say(&mut nb, "r39.apply", text).await;
    }
    Ok(())
}

/// Q2: two payloads under one explicit subject, both orders; subjectless
/// in a concept head; scalar subjectless numbers.
#[dialog_common::test]
async fn rvd_commands() -> Result<()> {
    const PING: &str = r#"
(command (:demo/ping {:n text}) {:the :demo.test/ping})
(claim (:demo/heard* text) {:the :demo.test/heard})
(assert (?task :demo/heard* ?n) (?task :demo/ping {:n ?n}))"#;
    let mut nb = Notebook::open().await?;
    say(&mut nb, "cmd.ping", PING).await;
    say(&mut nb, "cmd.xy", r#"(task:1 :demo/ping {:n "x"}) (task:1 :demo/ping {:n "y"})"#).await;
    say(&mut nb, "cmd.xy.read", "(select (task:1 :demo/heard* ?n))").await;
    say(&mut nb, "cmd.yx", r#"(task:2 :demo/ping {:n "y"}) (task:2 :demo/ping {:n "x"})"#).await;
    say(&mut nb, "cmd.yx.read", "(select (task:2 :demo/heard* ?n))").await;
    say(&mut nb, "cmd.ab", r#"(task:3 :demo/ping {:n "a"}) (task:3 :demo/ping {:n "b"})"#).await;
    say(&mut nb, "cmd.ab.read", "(select (task:3 :demo/heard* ?n))").await;
    say(&mut nb, "cmd.ba", r#"(task:4 :demo/ping {:n "b"}) (task:4 :demo/ping {:n "a"})"#).await;
    say(&mut nb, "cmd.ba.read", "(select (task:4 :demo/heard* ?n))").await;

    // Subjectless head of a concept and of a deduce.
    let mut nb = Notebook::open().await?;
    let text = "(claim (:n/text text) :demo.n/text) (claim (:n/up text) :demo.n/up)
                (assert (n:1 :n/text \"a\"))
                (concept (:n/up ?u) (?e :n/text ?t) (?t text/upper-case ?u))";
    println!("PROBE subjectless-concept-head check: {:?}", refusals(text));
    say(&mut nb, "subjectless.concept-head", text).await;
    say(&mut nb, "subjectless.concept-head.read", "(select (?e :n/up ?u))").await;
    let mut nb = Notebook::open().await?;
    let text = "(claim (:n/text text) :demo.n/text) (claim (:n/up text) :demo.n/up)
                (assert (n:1 :n/text \"a\"))
                (deduce (:n/up ?u) (?e :n/text ?t) (?t text/upper-case ?u))";
    println!("PROBE subjectless-deduce-head check: {:?}", refusals(text));
    say(&mut nb, "subjectless.deduce-head", text).await;
    say(&mut nb, "subjectless.deduce-head.read", "(select (?e :n/up ?u))").await;

    // Subjectless numbers: 5 and 5.0 under one any-claim.
    let mut nb = Notebook::open().await?;
    say(&mut nb, "num.claim", "(claim (:n/v any) :demo.n/v)").await;
    say(&mut nb, "num.write", "(:n/v 5) (:n/v 5.0)").await;
    say(&mut nb, "num.read", "(select (?e :n/v ?x))").await;
    // Subjectless retract.
    say(&mut nb, "num.retract", "(retract (:n/v 5) (?e :n/v 5))").await;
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
(command (:app/i! {:n integer}) :demo.app/i)
"#;

/// Q3: handler send typing.
#[dialog_common::test]
async fn rvd_send_typing() -> Result<()> {
    let cases = [
        // keyword constant to an entity field
        ("kw->entity", "(view/html (?p :app/page [:h1 {:onclick (:app/open! {:page ?n})} ?t]) (?p :app/title ?t) (?n = :foo))"),
        // entity constant to a text field
        ("entity->text", "(view/html (?p :app/page [:h1 {:onclick (:app/say! {:t ?n})} ?t]) (?p :app/title ?t) (?n = x:1))"),
        // entity/from output to a text field
        ("entityfrom->text", "(view/html (?p :app/page [:h1 {:onclick (:app/say! {:t ?n})} ?t]) (?p :app/title ?t) ({:relation :demo.app/title :payload ?t} entity/from ?n))"),
        // count of a text relation, sent to text (wrong) and natural (right)
        ("count->text", "(view/html (?p :app/page [:h1 {:onclick (:app/say! {:t ?n})} ?t]) (?p :app/title ?t) (?p :board/score* (count ?n)))"),
        ("count->natural", "(view/html (?p :app/page [:h1 {:onclick (:app/n! {:n ?n})} ?t]) (?p :app/title ?t) (?p :board/score* (count ?n)))"),
        // max of naturals to text (wrong) and natural (right)
        ("max->text", "(view/html (?p :app/page [:h1 {:onclick (:app/say! {:t ?n})} ?t]) (?p :app/title ?t) (?p :board/num* (max ?n)))"),
        ("max->natural", "(view/html (?p :app/page [:h1 {:onclick (:app/n! {:n ?n})} ?t]) (?p :app/title ?t) (?p :board/num* (max ?n)))"),
        // text/length to natural (right), to integer (right), to text (wrong)
        ("length->natural", "(view/html (?p :app/page [:h1 {:onclick (:app/n! {:n ?n})} ?t]) (?p :app/title ?t) (?t text/length ?n))"),
        ("length->integer", "(view/html (?p :app/page [:h1 {:onclick (:app/i! {:n ?n})} ?t]) (?p :app/title ?t) (?t text/length ?n))"),
        ("length->text", "(view/html (?p :app/page [:h1 {:onclick (:app/say! {:t ?n})} ?t]) (?p :app/title ?t) (?t text/length ?n))"),
        // = 5 to integer field (right), = -1 to natural (questionable)
        ("5->integer", "(view/html (?p :app/page [:h1 {:onclick (:app/i! {:n ?n})} ?t]) (?p :app/title ?t) (?n = 5))"),
        ("str->text-via-chain", "(view/html (?p :app/page [:h1 {:onclick (:app/open! {:page ?m})} ?t]) (?p :app/title ?t) (?n = \"x\") (?m = ?n))"),
        // = constant then a = to a fact-typed var (fact wins?)
        ("eq-both", "(view/html (?p :app/page [:h1 {:onclick (:app/open! {:page ?t})} ?t]) (?p :app/title ?t) (?t = \"x\"))"),
        // concat output to text (right)
        ("concat->text", "(view/html (?p :app/page [:h1 {:onclick (:app/say! {:t ?n})} ?t]) (?p :app/title ?t) ({:of ?t :with \"!\"} text/concatenate ?n))"),
        // math/sum (untyped) to entity field
        ("sum->entity", "(view/html (?p :app/page [:h1 {:onclick (:app/open! {:page ?n})} ?t]) (?p :app/title ?t) (?p :board/num* ?x) ({:of ?x :with 1} math/sum ?n))"),
        // inside unless only
        ("unless-only", "(view/html (?p :app/page [:h1 {:onclick (:app/open! {:page ?n})} ?t]) (?p :app/title ?t) (unless (?n = \"x\")))"),
        // reversed equality
        ("rev-eq", "(view/html (?p :app/page [:h1 {:onclick (:app/open! {:page ?n})} ?t]) (?p :app/title ?t) (\"x\" = ?n))"),
    ];
    for (label, view) in cases {
        let text = format!("{PAGE}\n{view}");
        println!("PROBE typing {label}: {:?}", refusals(&text));
    }
    // End to end for the keyword case: draw, fire, submit.
    for (label, view) in [cases[0], cases[1], cases[2]] {
        let mut nb = Notebook::open().await?;
        let document = format!("{PAGE}\n(assert (app:main :app/title \"Home\"))\n{view}");
        let submitted = nb.submit(&document).await;
        println!("PROBE e2e {label} submit: {:?}", submitted.as_ref().map(|_| ()).map_err(|e| format!("{e:#}")));
        if submitted.is_err() {
            continue;
        }
        let page = nb
            .page("(select (app:main :app/page {:html ?h}))", dialog_html::StringHost::default())
            .await;
        let Ok(mut page) = page else {
            println!("PROBE e2e {label} page: {:?}", page.err());
            continue;
        };
        nb.frame(&mut page).await?;
        println!("PROBE e2e {label} html: {}", page.html.host().html());
        let sent = page.html.fired(&dialog_html::Fired { binding: 0, data: Vec::new() });
        match sent {
            Ok(sent) => {
                let text = sent.text();
                println!("PROBE e2e {label} sent: {text:?}");
                if let Ok(text) = text {
                    say(&mut nb, &format!("e2e {label} post"), &text).await;
                }
            }
            Err(error) => println!("PROBE e2e {label} fired: ERR {error:?}"),
        }
    }
    Ok(())
}

/// Q3: BoundTwice orders and a mutual list cycle.
#[dialog_common::test]
async fn rvd_bound_twice() -> Result<()> {
    let base = "(claim (:app/title text) :demo.app/title) (claim (:app/page {:html any}) :demo.app/page) (claim (:app/c {:v any}) :demo.app/c)";
    for (label, body) in [
        ("given", "(view/html (?p :app/page ?h) (?p :app/title ?t) (?h = [:h1 ?t]) (?h = ?t))"),
        ("swapped", "(view/html (?p :app/page ?h) (?p :app/title ?t) (?h = ?t) (?h = [:h1 ?t]))"),
        ("t=h", "(view/html (?p :app/page ?h) (?p :app/title ?t) (?h = [:h1 ?t]) (?t = ?h))"),
        ("list-left", "(view/html (?p :app/page ?h) (?p :app/title ?t) ([:h1 ?t] = ?h) (?h = ?t))"),
        ("nested", "(view/html (?p :app/page ?h) (?p :app/title ?t) (?h = [:div [:h1 ?t]]) (?h = ?t))"),
        ("chain", "(view/html (?p :app/page ?h) (?p :app/title ?t) (?h = [:h1 ?t]) (?t = ?u) (?u = ?h))"),
        ("mutual-lists", "(view/html (?p :app/page ?h) (?p :app/title ?t) (?h = [:h1 ?x]) (?x = [:b ?h]))"),
        ("concept", "(concept (?p :app/c {:v ?h}) (?p :app/title ?t) (?h = [1 ?t]) (?h = ?t))"),
        ("concept-legit", "(concept (?p :app/c {:v ?h}) (?p :app/title ?t) (?h = [1 ?t]) (?g = ?t))"),
        ("concept-legit2", "(concept (?p :app/c {:v ?h}) (?p :app/title ?t) (?h = [1 ?t]) (?h = ?g) (?p :app/c {:v ?g}))"),
        ("select", "(select (?p :app/title ?t) (?h = [1 ?t]) (?h = ?t))"),
        ("deduce", "(deduce (?p :app/c {:v ?h}) (?p :app/title ?t) (?h = [1 ?t]) (?h = ?t))"),
    ] {
        let text = format!("{base}\n{body}");
        let refused = refusals(&text);
        println!("PROBE boundtwice {label}: {refused:?}");
        if refused.is_empty() {
            let mut nb = Notebook::open().await?;
            say(&mut nb, &format!("boundtwice {label} apply"), &format!("{text}\n(assert (p:1 :app/title \"Home\"))")).await;
        }
    }
    Ok(())
}

/// Q3: a document macro named `view`, and old spellings.
#[dialog_common::test]
async fn rvd_view_word() -> Result<()> {
    let mut nb = Notebook::open().await?;
    let text = r#"(claim (:app/title text) :demo.app/title)
(deduce {:when #{(expand (view ?e ?t))} :assert #{(syntax (assert (?e :app/title ?t)))} :name :view})
(view app:main "Hello")
(select (?e :app/title ?t))"#;
    println!("PROBE view-macro check: {:?}", refusals(text));
    say(&mut nb, "view-macro", text).await;
    let mut nb = Notebook::open().await?;
    for (label, text) in [
        ("plain-view", "(claim (:app/page {:html any}) :demo.app/page) (view (?p :app/page {:html [:p]}) (?p :app/page _))"),
        ("frobnicate", "(frobnicate 1)"),
        ("query", "(query (?t :todo/title ?x))"),
        ("template-view", "(claim (:app/title text) :demo.app/title) (claim (:app/page {:html any}) :demo.app/page) (view/html (?p :app/page [:ul (view todo :item)]) (?p :app/title ?t))"),
        ("template-map", "(claim (:app/title text) :demo.app/title) (claim (:app/page {:html any}) :demo.app/page) (view/html (?p :app/page [:ul {:view :row :of ?p}]) (?p :app/title ?t))"),
    ] {
        println!("PROBE word {label} check: {:?}", refusals(text));
        say(&mut nb, &format!("word {label}"), text).await;
    }
    Ok(())
}
