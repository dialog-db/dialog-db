#![allow(deprecated)]
use anyhow::Result;
use dialog_notation::syntax_rules::{Eval, Rules};
use dialog_notation::{Syntax, read};
use dialog_peer::helpers::test_session_with_peer;
const WAYS: [Eval; 2] = [Eval::Inverted, Eval::Engine];
const OVERDUE: &str = r#"(deduce (?f :syntax/expansion* `(?t :todo/overdue true)) :name :app/overdue
  (?f :syntax/form `(app/overdue ?t)))"#;
fn tree(t: &str) -> Result<Syntax> { Ok(Syntax::try_from(&read(t)?[0])?) }
async fn run(label: &str, text: &str, forms: &[&str]) -> Result<()> {
    for eval in WAYS {
        let (op, _p) = test_session_with_peer().await;
        let rules = match Rules::read_by(text, eval) { Ok(r) => r, Err(e) => { println!("## {label} {eval:?}: READ REFUSED {e:?}"); continue } };
        let forms: Vec<Syntax> = forms.iter().map(|f| tree(f)).collect::<Result<_>>()?;
        match rules.expand_with_origin(&forms, &op).await {
            Err(e) => println!("## {label} {eval:?}: ROUND FAILED {e}"),
            Ok((ex, rows)) => {
                for (f, e) in forms.iter().zip(&ex) { match e {
                    Ok(e) => println!("## {label} {eval:?}: {f} => {:?} warnings {:?}", e.forms.iter().map(|f| f.to_string()).collect::<Vec<_>>(), e.warnings),
                    Err(e) => println!("## {label} {eval:?}: {f} => ERR {e}") } }
                println!("   rows {}", rows.len());
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn together() -> Result<()> {
    let o = OVERDUE; let form = ["(app/overdue todo:1)"];
    let claims = "(claim (:app/a* any) :demo.app/a)\n(claim (:app/b* any) :demo.app/b)\n(claim (:app/c* any) :demo.app/c)\n(claim (:app/d* any) :demo.app/d)\n(claim (:app/n* natural) :demo.app/n)\n";
    let w = |c: &str, r: &str| format!("(deduce (?f :app/{c}* 1) (?f :syntax/form `(app/overdue ?t)) (unless (?f :app/{r}* _)))\n");
    let p = |c: &str, r: &str| format!("(deduce (?f :app/{c}* 1) (?f :syntax/form `(app/overdue ?t)) (?f :app/{r}* _))\n");
    let reader = "(deduce (?f :syntax/warning* \"A\") (?f :app/a* _))\n";
    run("two cycles", &format!("{claims}{o}{reader}{}{}{}{}", w("a","b"), w("b","a"), w("c","d"), w("d","c")), &form).await?;
    run("innocent self-recursion", &format!("{claims}{o}{reader}{}{}{}", w("a","b"), w("b","a"), p("a","a")), &form).await?;
    run("two concluders of a", &format!("{claims}{o}{reader}{}{}{}", w("a","b"), p("a","b"), w("b","a")), &form).await?;
    run("self", &format!("{claims}{o}{reader}{}", w("a","a")), &form).await?;
    run("positive loop", &format!("{claims}{o}{reader}{}{}", p("a","b"), p("b","a")), &form).await?;
    run("fold cycle", &format!("{claims}{o}{reader}(deduce (?f :app/n* (count ?x)) (?f :app/a* ?x))\n(deduce (?f :app/a* ?n) (?f :app/n* ?n))"), &form).await?;
    let other = "(deduce (?f :app/a* 1) (?f :syntax/form `(app/one ?t)) (unless (?f :app/b* _)))\n(deduce (?f :app/b* 1) (?f :syntax/form `(app/two ?t)) (unless (?f :app/a* _)))\n";
    run("apart by operator", &format!("{claims}{o}{reader}{other}"), &form).await?;
    Ok(())
}
#[tokio::test]
async fn concepts() -> Result<()> {
    let x = |w: &str| format!("({w} (?f :syntax/expansion* `(assert (?t :todo/overdue true))) (?f :syntax/form `(app/overdue ?t)))\n");
    let form = ["(app/overdue todo:1)"];
    for w in ["concept", "deduce", "effect", "view"] { run(w, &x(w), &form).await?; }
    run("concept+deduce same", &format!("{}{}", x("concept"), x("deduce")), &form).await?;
    let c = "(claim (:app/a* any) :demo.app/a)\n";
    for w in ["concept","deduce"] {
      run(&format!("own {w}"), &format!("{c}{}({w} (?f :app/a* 1) (?f :syntax/form `(app/overdue ?t)))\n(deduce (?f :syntax/warning* \"A\") (?f :app/a* _))", x("deduce")), &form).await?;
      run(&format!("own unclaimed {w}"), &format!("{}({w} (?f :app/q* 1) (?f :syntax/form `(app/overdue ?t)))\n(deduce (?f :syntax/warning* \"A\") (?f :app/q* _))", x("deduce")), &form).await?;
      run(&format!("map head {w}"), &format!("{}({w} (?f :app/q {{:v ?t}}) (?f :syntax/form `(app/overdue ?t)))\n(deduce (?f :syntax/warning* \"A\") (?f :app/q {{:v _}}))", x("deduce")), &form).await?;
      run(&format!("core {w}"), &format!("({w} {{:when #{{(?f :syntax/form `(app/overdue ?t))}} :assert #{{(?f :syntax/expansion* `(assert (?t :todo/overdue true)))}}}})"), &form).await?;
      run(&format!("name {w}"), &format!("({w} (?f :syntax/expansion* `(assert (?t :todo/overdue true))) :name :app/mine (?f :syntax/form `(app/overdue ?t)))"), &form).await?;
      run(&format!("refusal {w}"), &format!("({w} (refusal \"no\") (?f :syntax/form `(app/overdue ?t)))"), &form).await?;
    }
    let (op, _p) = test_session_with_peer().await;
    for (l, t) in [
      ("quoted value", "(claim (:todo/form* any) :demo.todo/form)\n(W (?t :todo/form* '(a 1)) (?t :demo.todo/done true))".to_string()),
      ("backtick value", "(claim (:todo/form* any) :demo.todo/form)\n(claim (:todo/done boolean) :demo.todo/done)\n(W (?t :todo/form* `(a ?d)) (?t :todo/done ?d))".to_string()),
      ("syntax bad", "(W (?f :syntax/expansion* `(app/out ?t)))\n(app/overdue 1)".to_string()),
      ("syntax bad2", "(W (?f :syntax/expansion `(app/out ?z)) (?f :syntax/form `(app/overdue ?t)))\n(app/overdue 1)".to_string()),
      ("nested in expansion", "(deduce (?f :syntax/expansion* `(W (?x :app.z/late* ?v) (?x :app.z/due ?v))) (?f :syntax/form `(app/late ?t)))\n(claim (:app.z/late* any) :app.z/late)(claim (:app.z/due any) :app.z/due)\n(app/late 1)".to_string()),
      ("shared relation", "(claim (:app/a* any) :demo.app/a)\n(W (?f :app/a* 1) (?f :syntax/form `(app/overdue ?t)))\n(deduce (?f :syntax/warning* \"A\") (?f :app/a* _))\n(deduce (?f :syntax/expansion* `(assert (?t :demo.todo/x 1))) (?f :syntax/form `(app/overdue ?t)))\n(app/overdue todo:1)".to_string()),
    ] { for w in ["concept","deduce"] {
        let t = t.replace("(W ", &format!("({w} "));
        match dialog_notation::syntax_rules::check(&mut dialog_notation::Analyzer::new()?, &t, &op).await {
          Err(e) => println!("%% {l} {w}: ERR {e}"),
          Ok(c) => println!("%% {l} {w}: steps {} origin {} diags {:?}", c.steps().len(), c.origin().len(), c.diagnostics().iter().map(|d| d.message.to_string().chars().take(230).collect::<String>()).collect::<Vec<_>>()),
        } } }
    Ok(())
}
