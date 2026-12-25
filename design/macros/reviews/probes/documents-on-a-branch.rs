use anyhow::Result;
use dialog_notation::syntax_rules::{check_on, stored};
use dialog_notation::{Analyzer, Syntax, apply, check, read};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_repository::RepositoryExt as _;
use dialog_repository::Download;

fn tree(text: &str) -> Result<Syntax> { Ok(Syntax::try_from(&read(text)?[0])?) }
fn x(p: &str, t: &str) -> String { format!("(deduce {{:when #{{(?f :syntax/form `{p})}} :assert #{{(?f :syntax/expansion* `{t})}}}})") }
fn show(c: &dialog_notation::Checked) -> String { format!("steps {} diags {:?}", c.steps().len(), c.diagnostics().iter().map(|d| (format!("{:?}", d.severity()), d.path.clone(), d.span.map(|s| s.start.line), d.message.chars().take(170).collect::<String>())).collect::<Vec<_>>()) }

/// Fresh variables are numbered over the process: number them anew.
fn number(s: &str) -> String {
    let mut seen = std::collections::HashMap::new(); let mut out = String::new(); let mut parts = s.split("\"__"); out.push_str(parts.next().unwrap_or_default());
    for p in parts { let end = p.find(|c: char| !c.is_ascii_digit()).unwrap_or(p.len()); let n = seen.len(); let k = *seen.entry(p[..end].to_string()).or_insert(n); out.push_str(&format!("\"__v{k}{}", &p[end..])); }
    out
}
#[tokio::test]
async fn ordinary() -> Result<()> {
    let (op, profile) = test_session_with_peer().await;
    let repo = test_repo(&op, &profile).await;
    let none = repo.branch("none").open().perform(&op).await?;
    let some = repo.branch("some").open().perform(&op).await?;
    let mut docs: Vec<(String, String)> = Vec::new();
    for f in std::fs::read_dir("tests/fixtures")? { let p = f?.path(); if p.extension().is_some_and(|e| e == "clj") { docs.push((p.file_name().unwrap().to_string_lossy().into(), std::fs::read_to_string(&p)?)); } }
    docs.sort();
    let c = "(claim (:a/x any) :demo.a/x)\n(claim (:a/y any) :demo.a/y)\n";
    let bad = ["(assert (t:1 :a/none 1))", "(assert (t:1 :a/x 1)) (assert (t:1 :a/x 1))", "(frob 1 2)", "(app/none 1)", "(deduce (?x :a/y ?z) (?x :a/x ?w))", "(deduce (?x :a/y ?w) (?x :a/x ?w)) (deduce (?x :a/y ?w) (?x :a/x ?w))",
      "(select (?x :a/x ?y)) (select (?x :a/x ?y))", "(assert (t:1 :syntax-form/value 1))", "(assert (t:1 :a/x \"syntax-rule/x\"))", "(assert (t:1 :a/x '(app/greet 1)))", "(assert (t:1 :a/x '(app/greet ?x)))", "(select (?x :a/x {:k (app/greet 1)}))", "; note\n(assert (t:1 :a/x 1)) ; after\n; @deprecated\n(claim (:a/z text) :demo.a/z)", "(assert (t:1 :a/none 1)) (assert (t:1 :a/nope 1))", "(claim (:syntax/form any) :demo.a/f)", "(select (?x :a/x #{(app/greet 1)}))", "(deduce {:when #{(?x :a/x ?w) (unless (?x :a/y ?w))} :assert #{(?x :a/y ?w)}})", "(", "", "; only"];
    docs.extend(bad.iter().map(|b| (b.to_string(), format!("{c}{b}"))));
    let analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    for (at, r) in [x("(app/greet ?x)", "(assert (?x :a/x 1))"), x("(app/none ?x ?y)", "(assert (?x :a/x 1))")].iter().enumerate() { let _ = at; some.transaction().assert(stored(&tree(r)?, &[])?).commit().publish().perform(&op).await?; }
    for (name, text) in &docs {
        let plain = check(&analyzer, text);
        { let again = check(&analyzer, text); if number(&format!("{:?}", again.steps())) != number(&format!("{:?}", plain.steps())) { println!("## control {name:?}: check differs from itself"); } }
        for (b, branch) in [("empty", &none), ("rules", &some)] {
            match check_on(&analyzer, branch, text, &op).await {
                Err(e) => println!("## {b} {name:?}: ERR {e}; plain {}", show(&plain)),
                Ok(on) => { let cut = |s: String| { let a = s.find("origin: Origins(").unwrap(); let b = s.rfind(", landing: Landing").unwrap(); number(&format!("{}{}", &s[..a], &s[b..])) }; let (p, o) = (cut(format!("{plain:?}")), cut(format!("{on:?}")));
                    let words = |s: &str| { let mut w: Vec<String> = s.split(|c: char| " ,(){}[]".contains(c)).map(|w| if w.contains("__v") { "fresh".into() } else { w.to_string() }).collect(); w.sort(); w };
                    if p == o || words(&p) == words(&o) { println!("## {b} {name:?}: same") } else {
                        let at = p.bytes().zip(o.bytes()).position(|(a, b)| a != b).unwrap_or(0);
                        let cut = |s: &str| s.chars().skip(at.saturating_sub(120)).take(260).collect::<String>();
                        println!("## {b} {name:?}: DIFFERENT\n   plain {}\n   on    {}\n   P {}\n   O {}", show(&plain), show(&on), cut(&p), cut(&o)); } }
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn peers() -> Result<()> {
    let (op, profile) = test_session_with_peer().await;
    let repo = test_repo(&op, &profile).await;
    let claims = "(claim (:app.d/a* any) :app.d/a)\n(claim (:app.d/b* any) :app.d/b)\n";
    let w = |c: &str, r: &str| format!("(deduce {{:when #{{(?f :syntax/form `(app/d ?x)) (unless (?f :app.d/{r}* _))}} :assert #{{(?f :app.d/{c}* 1)}}}})");
    let (a, b) = (w("a", "b"), w("b", "a"));
    let read = "(deduce {:when #{(?f :app.d/a* _)} :assert #{(?f :syntax/warning* \"has a\")}})";
    let names = "(claim (:n/x any) :demo.n/x)\n";
    let main = repo.branch("main").open().perform(&op).await?;
    let feature = repo.branch("feature").open().perform(&op).await?;
    feature.set_upstream(main.clone()).perform(&op).await?;
    let mut an = Analyzer::new()?;
    let text_a = format!("{claims}{a}\n{read}");
    let ca = check_on(&an, &main, &text_a, &op).await?;
    println!("@@ A is {} B is {}", stored(&tree(&a)?, &[tree("(claim (:app.d/a* any) :app.d/a)")?, tree("(claim (:app.d/b* any) :app.d/b)")?])?.entity(), stored(&tree(&b)?, &[tree("(claim (:app.d/a* any) :app.d/a)")?, tree("(claim (:app.d/b* any) :app.d/b)")?])?.entity());
    println!("@@ doc A on main: {}", show(&ca));
    apply(&mut an, &main, &ca, &op).await?;
    let text_b = format!("{claims}{b}");
    let mut an2 = Analyzer::new()?;
    let cb = check_on(&an2, &feature, &text_b, &op).await?;
    println!("@@ doc B on feature: {}", show(&cb));
    apply(&mut an2, &feature, &cb, &op).await?;
    feature.pull(Download::MinimalRanges).perform(&op).await?;
    for (l, t) in [("use", format!("{names}(app/d 1)")), ("A again", text_a.clone()), ("B again", text_b.clone())] {
        for f in ["an", "an2"] { let an = if f == "an" { &an } else { &an2 };
        match check_on(an, &feature, &t, &op).await { Ok(c) => { println!("@@ merged, {l} {f}: {}", show(&c)); if l != "use" { let mut fresh = Analyzer::new()?; println!("      apply {:?}", apply(&mut fresh, &feature, &c, &op).await.map(|_| ()).map_err(|e| e.to_string().chars().take(200).collect::<String>())); } }, Err(e) => println!("@@ merged, {l}: ERR {e}") } }
    }
    println!("@@ A twice on main: {}", show(&check_on(&an, &main, &text_a, &op).await?));
    Ok(())
}

#[tokio::test]
async fn takeover() -> Result<()> {
    for (l, rules, doc) in [
        ("view/html", vec![x("(view/html ?x)", "(view/html [:p \"owned\"])"), x("(view/html ... ?x)", "(view/other ... ?x)")], std::fs::read_to_string("tests/fixtures/todo.clj")?),
        ("keyword word", vec![x("(entity/from ?x)", "(entity/from 1)")], std::fs::read_to_string("tests/fixtures/todo.clj")?),
        ("views renamed", vec!["(deduce {:when #{(?f :syntax/form `(view/html ?head ... ?x))} :assert #{(?f :syntax/expansion* `(claim (:n/x any) :demo.n/x))}})".into()], std::fs::read_to_string("tests/fixtures/table.clj")? + "\n" + &std::fs::read_to_string("tests/fixtures/table-views.clj")?),
        ("views denied", vec!["(deduce {:when #{(?f :syntax/form `(view/html ... ?x))} :assert #{(?f :syntax/error* \"no views\")}})".into()], std::fs::read_to_string("tests/fixtures/table.clj")? + "\n" + &std::fs::read_to_string("tests/fixtures/table-views.clj")?),
        ("error rule", vec!["(deduce {:when #{(?f :syntax/form `(view/html ... ?x))} :assert #{(?f :syntax/error* \"no views\")}})".into()], std::fs::read_to_string("tests/fixtures/table-views.clj")?),
        ("own beats", vec![x("(app/w ?x)", "(assert (?x :n/x 1))")], format!("(claim (:n/x any) :demo.n/x)\n{}\n(app/w t:1)", x("(app/w ?x)", "(assert (?x :n/x 2))"))),
        ("chained peer", vec![x("(app/w ?x)", "(app/v ?x)"), x("(app/v ?x)", "(retract (?x :n/x 1))")], "(claim (:n/x any) :demo.n/x)\n(app/w t:1)".to_string()),
        ("expands to a rule", vec![x("(app/w ?x)", "(deduce {:when #{(?f :syntax/form `(app/k ?y))} :assert #{(?f :syntax/expansion* `(assert (?y :n/x 1)))}})")], "(claim (:n/x any) :demo.n/x)\n(app/w t:1)".to_string()),
        ("expands to a claim", vec![x("(app/w ?x)", "(claim (:n/x any) :demo.n/x)")], "(app/w t:1)\n(assert (t:1 :n/x 1))".to_string()),
    ] {
        let (op, profile) = test_session_with_peer().await;
        let repo = test_repo(&op, &profile).await;
        let branch = repo.branch("main").open().perform(&op).await?;
        for r in rules { match stored(&tree(&r)?, &[]) { Ok(s) => { branch.transaction().assert(s).commit().publish().perform(&op).await?; } Err(e) => println!("%% {l}: NOT STORED {e}") } }
        let an = Analyzer::new()?.with_policies(dialog_html::policies());
        println!("%% {l}: plain {}", show(&check(&an, &doc)));
        match check_on(&an, &branch, &doc, &op).await { Ok(c) => println!("%% {l}: on    {} warnings/origin {}", show(&c), c.origin().len()), Err(e) => println!("%% {l}: ERR {e}") }
    }
    Ok(())
}
