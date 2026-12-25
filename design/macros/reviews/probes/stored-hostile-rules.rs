#![allow(deprecated)]
use anyhow::Result;
use dialog_notation::syntax_rules::{Rules, expand_stored, stored, told};
use dialog_notation::{Syntax, read};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_query::definition::syntax::SyntaxRule;
use dialog_repository::RepositoryExt as _;
use std::time::Instant;

fn tree(text: &str) -> Result<Syntax> { Ok(Syntax::try_from(&read(text)?[0])?) }
fn rule(when: &str, assert: &str) -> String { format!("(deduce {{:when #{{{when}}} :assert #{{{assert}}}}})") }
fn x(p: &str, t: &str) -> String { rule(&format!("(?f :syntax/form `{p})"), &format!("(?f :syntax/expansion* `{t})")) }

async fn go(label: &str, claims: &[&str], rules: &[String], forms: &[&str]) -> Result<()> {
    let claims: Vec<Syntax> = claims.iter().map(|c| tree(c)).collect::<Result<_>>()?;
    let (op, profile) = test_session_with_peer().await;
    let repo = test_repo(&op, &profile).await;
    let branch = repo.branch("main").open().perform(&op).await?;
    for r in rules {
        let made: SyntaxRule = match stored(&tree(r)?, &claims) { Ok(s) => s, Err(e) => { println!("## {label}: NOT STORED {e}"); continue } };
        if let Err(e) = branch.transaction().assert(made).commit().publish().perform(&op).await { println!("## {label}: COMMIT REFUSED {e}"); }
    }
    let forms: Vec<Syntax> = forms.iter().map(|f| tree(f)).collect::<Result<_>>()?;
    let at = Instant::now();
    match expand_stored(&forms, &mut branch.syntax_rules(), &op).await {
        Err(e) => println!("## {label}: WHOLE COMPILE FAILED {e}"),
        Ok(c) => {
            for (f, m) in forms.iter().zip(&c.forms) { println!("## {label}: {f} => {}", match m { Ok(e) => format!("{:?} warnings {:?}", e.forms.iter().map(|f| f.to_string().chars().take(80).collect::<String>()).collect::<Vec<_>>(), e.warnings), Err(e) => format!("ERR {}", e.to_string().chars().take(160).collect::<String>()) }); }
            println!("   unread {:?} {:?}", c.unread.values().map(|v| v.chars().take(160).collect::<String>()).collect::<Vec<_>>(), at.elapsed());
        }
    }
    Ok(())
}
const OK: &str = "(app/ok 1)";
fn ok() -> String { x("(app/ok ?x)", "(assert (?x :app/fine true))") }

#[tokio::test]
async fn hostile() -> Result<()> {
    let h = "(app/h 5)";
    let f = "(?f :syntax/form `(app/h ?x))";
    let cases: Vec<(&str, Vec<&str>, Vec<String>, Vec<&str>)> = vec![
        ("control", vec![], vec![x("(app/h ?x)", "(app/ok ?x)")], vec![OK, h]),
        ("chained word only", vec![], vec![x("(app/h ?x)", "(app/ok ?x)")], vec![h]),
        ("text expansion", vec![], vec![rule(f, "(?f :syntax/expansion* \"text\")")], vec![OK, h]),
        ("bare variable", vec![], vec![rule(f, "(?f :syntax/expansion* ?x)")], vec![OK, h, "(app/h \"s\")", "(app/h [1])"]),
        ("doubling", vec![], vec![x("(app/h ?x)", "(app/h [?x ?x])")], vec![OK, h]),
        ("doubling first", vec![], vec![x("(app/h ?x)", "(app/h [?x ?x])")], vec![h, OK]),
        ("wrong subject", vec![], vec![rule(f, "(?x :syntax/expansion* `(assert (?x :app/y 1)))")], vec![OK, h, "(app/h todo:1)"]),
        ("any form", vec![], vec![rule("(?f :syntax/form ?any)", "(?f :syntax/error* \"no\")")], vec![OK, h]),
        ("any form blank", vec![], vec![rule("(?f :syntax/form _)", "(?f :syntax/error* \"no\")")], vec![OK, h]),
        ("any operator", vec![], vec![rule("(?f :syntax/form `(?op ?x))", "(?f :syntax/error* \"no\")")], vec![OK, h]),
        ("other form", vec![], vec![rule("(?f :syntax/form `(app/h ?x)) (?g :syntax/form `(app/ok ?y))", "(?g :syntax/error* \"by h\")")], vec![OK, h]),
        ("error number", vec![], vec![rule(f, "(?f :syntax/error* 5)")], vec![OK, h]),
        ("error var", vec![], vec![rule(f, "(?f :syntax/error* ?x)")], vec![OK, h, "(app/h \"s\")"]),
        ("warning map", vec![], vec![rule(f, "(?f :syntax/warning* {:a ?x})")], vec![OK, h]),
        ("unknown syntax relation", vec![], vec![rule(f, "(?f :syntax/nothing* ?x)")], vec![OK, h]),
        ("claim number", vec![], vec![rule(f, "(?f :syntax/claim* ?x)")], vec![OK, h]),
        ("formula", vec![], vec![rule("(?f :syntax/form `(app/h ?x)) (?x > 3)", "(?f :syntax/warning* \"big\")")], vec![OK, h, "(app/h \"s\")"]),
        ("two types", vec!["(claim (:app.h/a* any) :app.h/a)"], vec![rule(f, "(?f :app.h/a* ?x)"), rule("(?f :app.h/a* ?x)", "(?f :syntax/warning* ?x)")], vec![OK, h, "(app/h \"s\")"]),
        ("bare word", vec![], vec![x("(h ?x)", "(app/ok ?x)")], vec![OK, "(h 5)"]),
        ("no operator call", vec![], vec![rule("(?f :syntax/form `[?x])", "(?f :syntax/error* \"no\")")], vec![OK, "[1]"]),
        ("fact form", vec![], vec![x("(?s :app/thing ?v)", "(assert (?s :app/z ?v))")], vec![OK, "(todo:1 :app/thing 3)"]),
    ];
    for (label, claims, mut rules, forms) in cases {
        rules.push(ok());
        go(label, &claims, &rules, &forms).await.unwrap_or_else(|e| println!("## {label}: FAILED {e}"));
    }
    Ok(())
}
#[tokio::test]
async fn cost() -> Result<()> {
    let c = "(claim (:app.loop/a* any) :app.loop/a)";
    let clash = |v: &str| rule("(?f :syntax/form `(app/ok ?w)) (?f :app.loop/a* ?x)", &format!("(?f :app.loop/a* {v})"));
    for n in [5usize, 10, 20, 40, 80] { for bad in [false, true] {
        let mut rules: Vec<String> = (0..n).map(|i| rule(&format!("(?f :syntax/form `(app/ok {i} ?x))"), "(?f :syntax/warning* \"w\")")).collect();
        rules.push(ok());
        if bad { rules.push(clash("\"t\"")); rules.push(clash("true")); }
        go(&format!("cost n={n} clash={bad}"), &[c], &rules, &[OK]).await?;
    } }
    Ok(())
}
#[test]
fn text_back() -> Result<()> { let s = stored(&tree(&x("(app/h ?x)", "(app/ok ?x)"))?, &[])?; println!("%% {}", told([&s])?[0]); let _ = Rules::of(&told([&s])?)?; Ok(()) }
