use dialog_notation::syntax_rules::check;
use dialog_notation::{Analyzer, apply};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
#[tokio::test]
async fn again() -> anyhow::Result<()> {
    let claims = "(claim (:p/given* text) :demo.p/given)(claim (:p/family* text) :demo.p/family)(claim (:p/full* text) :demo.p/full)";
    for (name, rule, uses) in [
("eq, reader first", "(claim (:my/part* any) :demo.my/part)(claim (:my/other* any) :demo.my/other)(deduce (?f :syntax/expansion* `(assert (t:1 :p/full* \"q\"))) (?f :syntax/form `(app/q ... _)) (?f :my/part* ?name) (?name = 1))", vec!["(claim (:my/part* any) :demo.my/part)(deduce (?f :my/part* ?x) (?f :syntax/form `(app/q ?x)))", "(app/q 1)", "(claim (:c/v* text) :demo.c/v)"]),
("eq, writer first", "(claim (:my/part* any) :demo.my/part)(claim (:my/other* any) :demo.my/other)(deduce (?f :my/part* ?x) (?f :syntax/form `(app/q ?x)))", vec!["(claim (:my/part* any) :demo.my/part)(deduce (?f :syntax/expansion* `(assert (t:1 :p/full* \"q\"))) (?f :syntax/form `(app/q ... _)) (?f :my/part* ?name) (?name = 1))", "(app/q 1)"]),
("kind, reader first", "(claim (:my/part* any) :demo.my/part)(claim (:my/other* any) :demo.my/other)(deduce (?f :syntax/expansion* `(assert (t:1 :p/full* \"q\"))) (?f :syntax/form `(app/q ... _)) (?f :my/part* ?name) (keyword ?name))", vec!["(claim (:my/part* any) :demo.my/part)(deduce (?f :my/part* ?x) (?f :syntax/form `(app/q ?x)))", "(app/q 1)", "(claim (:c/v* text) :demo.c/v)"]),
("kind, writer first", "(claim (:my/part* any) :demo.my/part)(claim (:my/other* any) :demo.my/other)(deduce (?f :my/part* ?x) (?f :syntax/form `(app/q ?x)))", vec!["(claim (:my/part* any) :demo.my/part)(deduce (?f :syntax/expansion* `(assert (t:1 :p/full* \"q\"))) (?f :syntax/form `(app/q ... _)) (?f :my/part* ?name) (keyword ?name))", "(app/q 1)"]),
("unless, reader first", "(claim (:my/part* any) :demo.my/part)(claim (:my/other* any) :demo.my/other)(deduce (?f :syntax/expansion* `(assert (t:1 :p/full* \"q\"))) (?f :syntax/form `(app/q ... _)) (?f :my/part* ?name) (unless (?name = 1)))", vec!["(claim (:my/part* any) :demo.my/part)(deduce (?f :my/part* ?x) (?f :syntax/form `(app/q ?x)))", "(app/q 1)", "(claim (:c/v* text) :demo.c/v)"]),
("unless, writer first", "(claim (:my/part* any) :demo.my/part)(claim (:my/other* any) :demo.my/other)(deduce (?f :my/part* ?x) (?f :syntax/form `(app/q ?x)))", vec!["(claim (:my/part* any) :demo.my/part)(deduce (?f :syntax/expansion* `(assert (t:1 :p/full* \"q\"))) (?f :syntax/form `(app/q ... _)) (?f :my/part* ?name) (unless (?name = 1)))", "(app/q 1)"]),
("two names, reader first", "(claim (:my/part* any) :demo.my/part)(claim (:my/other* any) :demo.my/other)(deduce (?f :syntax/expansion* `(assert (t:1 :p/full* \"q\"))) (?f :syntax/form `(app/q ... _)) (?f :my/part* ?name) (?f :my/other* ?name) (?name = 1))", vec!["(claim (:my/part* any) :demo.my/part)(deduce (?f :my/part* ?x) (?f :syntax/form `(app/q ?x)))", "(app/q 1)", "(claim (:c/v* text) :demo.c/v)"]),
("two names, writer first", "(claim (:my/part* any) :demo.my/part)(claim (:my/other* any) :demo.my/other)(deduce (?f :my/part* ?x) (?f :syntax/form `(app/q ?x)))", vec!["(claim (:my/part* any) :demo.my/part)(deduce (?f :syntax/expansion* `(assert (t:1 :p/full* \"q\"))) (?f :syntax/form `(app/q ... _)) (?f :my/part* ?name) (?f :my/other* ?name) (?name = 1))", "(app/q 1)"]),
("no reader test, reader first", "(claim (:my/part* any) :demo.my/part)(claim (:my/other* any) :demo.my/other)(deduce (?f :syntax/expansion* `(assert (t:1 :p/full* \"q\"))) (?f :syntax/form `(app/q ... _)) (?f :my/part* ?name) )", vec!["(claim (:my/part* any) :demo.my/part)(deduce (?f :my/part* ?x) (?f :syntax/form `(app/q ?x)))", "(app/q 1)", "(claim (:c/v* text) :demo.c/v)"]),
("no reader test, writer first", "(claim (:my/part* any) :demo.my/part)(claim (:my/other* any) :demo.my/other)(deduce (?f :my/part* ?x) (?f :syntax/form `(app/q ?x)))", vec!["(claim (:my/part* any) :demo.my/part)(deduce (?f :syntax/expansion* `(assert (t:1 :p/full* \"q\"))) (?f :syntax/form `(app/q ... _)) (?f :my/part* ?name) )", "(app/q 1)"])
    ] {
        for stored in [false, true] {
            let (op, profile) = test_session_with_peer().await;
            let repo = test_repo(&op, &profile).await;
            let branch = repo.branch("main").open().perform(&op).await?;
            let mut a = Analyzer::new()?;
            let facts = "(assert (t:1 :p/given* \"a\")) (assert (t:1 :p/family* \"a\")) (assert (t:2 :p/given* \"a\")) (assert (t:2 :p/family* \"b\"))";
            let mut texts: Vec<String> = if stored { vec![claims.into(), rule.into()] } else { vec![format!("{claims}{rule}{}", uses[0])] };
            texts.extend(uses.iter().skip(if stored { 0 } else { 1 }).map(|u| u.to_string()));
            texts.insert(1, facts.into());
            for t in &texts {
                let mut out = vec![];
                match check(&a, &branch, t, &op).await {
                    Err(e) => out.push(format!("ERR {e}")),
                    Ok(c) => { out.extend(c.diagnostics().iter().map(|d| format!("SAYS {}", d.message.chars().take(420).collect::<String>())));
                        if c.refusals().next().is_none() { match apply(&mut a, &branch, &c, &op).await { Ok(r) => for f in r.answers.forms { out.push(match f.answered { Ok(r) => format!("{} rows", r.len()), Err(e) => format!("ERR {e}") }) }, Err(e) => out.push(format!("apply ERR {e}")) } } }
                }
                if !out.is_empty() { println!("%% {name} stored {stored} | {} | {}", t.chars().rev().take(60).collect::<String>().chars().rev().collect::<String>(), out.join(" ; ")); }
            }
        }
    }
    Ok(())
}
