#![allow(deprecated)]
use anyhow::Result;
use dialog_notation::syntax_rules::{Eval, Rules};
use dialog_notation::{Syntax, read};
use dialog_peer::helpers::test_session_with_peer;
const WAYS: [Eval; 2] = [Eval::Inverted, Eval::Engine];
fn tree(t: &str) -> Result<Syntax> {
    Ok(Syntax::try_from(&read(t)?[0])?)
}
async fn run(label: &str, text: &str, forms: &[&str]) -> Result<()> {
    for eval in WAYS {
        let (op, _p) = test_session_with_peer().await;
        let rules = match Rules::read_by(text, eval) {
            Ok(r) => r,
            Err(e) => {
                println!("## {label} {eval:?}: READ REFUSED {e:?}");
                continue;
            }
        };
        let forms: Vec<Syntax> = forms.iter().map(|f| tree(f)).collect::<Result<_>>()?;
        match rules.expand_with_origin(&forms, &op).await {
            Err(e) => println!("## {label} {eval:?}: ROUND FAILED {e}"),
            Ok((ex, rows)) => {
                for (f, e) in forms.iter().zip(&ex) {
                    match e {
                        Ok(e) => println!(
                            "## {label} {eval:?}: {f} => {:?} warnings {:?}",
                            e.forms.iter().map(|f| f.to_string()).collect::<Vec<_>>(),
                            e.warnings
                        ),
                        Err(e) => println!("## {label} {eval:?}: {f} => ERR {e}"),
                    }
                }
                println!("   rows {}", rows.len());
            }
        }
    }
    Ok(())
}

fn rule(p: &str, t: &str) -> String {
    format!("(deduce (?f :syntax/expansion `(app/out {t})) (?f :syntax/form `(app/in {p})))")
}
#[tokio::test]
async fn probe() -> Result<()> {
    let r = |p: &str, t: &str, x: &str| {
        format!("(deduce (?f :syntax/expansion `(app/out {t})) (?f :syntax/form `(app/in {p})) {x})")
    };
    run("ctl-call", &(rule("a: ?x ... _",":t")), &["(app/in a: 1)", "(app/in a: 1 b: 2)"]).await.unwrap_or_else(|e| println!("## ctl-call FAILED {e}"));
    run("ctl-call-only", &(rule("... _",":t")), &["(app/in)", "(app/in b: 2)"]).await.unwrap_or_else(|e| println!("## ctl-call-only FAILED {e}"));
    run("ctl-eq", &(r("?x",":t","(?x = 1)")), &["(app/in 1)", "(app/in 2)"]).await.unwrap_or_else(|e| println!("## ctl-eq FAILED {e}"));
    run("ctl-eq-held", &(r("?x",":t","(?x = `1)")), &["(app/in 1)", "(app/in 2)"]).await.unwrap_or_else(|e| println!("## ctl-eq-held FAILED {e}"));
    run("ctl-eq-unless", &(r("?x",":t","(unless (?x = `1))")), &["(app/in 1)", "(app/in 2)"]).await.unwrap_or_else(|e| println!("## ctl-eq-unless FAILED {e}"));
    run("ctl-eq-unless-bare", &(r("?x",":t","(unless (?x = 1))")), &["(app/in 1)", "(app/in 2)"]).await.unwrap_or_else(|e| println!("## ctl-eq-unless-bare FAILED {e}"));
    run("opt-unless-held", &(r("{:a (option ?x) ... _}",":t","(unless (?x = `1))")), &["(app/in {:b 1})", "(app/in {:a 1})", "(app/in {:a 2})"]).await.unwrap_or_else(|e| println!("## opt-unless-held FAILED {e}"));
    run("quote2", &(rule("{:a ~(quote (option x))}",":t")), &["(app/in {:a (option x)})"]).await.unwrap_or_else(|e| println!("## quote2 FAILED {e}"));
    run("quote3", &(rule("{:a `(option x)}",":t")), &["(app/in {:a (option x)})", "(app/in {})"]).await.unwrap_or_else(|e| println!("## quote3 FAILED {e}"));
    run("quote4", &(rule("{:a (option (option x))}",":t")), &["(app/in {:a (option x)})", "(app/in {})"]).await.unwrap_or_else(|e| println!("## quote4 FAILED {e}"));
    run("deep-control", &(r("#{... ?s}","[... ?a] ?m","(?s collection/member ?m) (?m = `(assert ... ?a))")), &["(app/in #{(assert 1 2)})"]).await.unwrap_or_else(|e| println!("## deep-control FAILED {e}"));
    run("deep-list-ctl", &(r("#{... ?s}","[... ?a]","(?s collection/member ?m) (?m = `[... ?a])")), &["(app/in #{[1 2]})"]).await.unwrap_or_else(|e| println!("## deep-list-ctl FAILED {e}"));
    run("two-orders", &(rule("#{... (a ?a) ... (b ?b)}","#{... ?a} #{... ?b}")+&rule("#{... (b ?y) ... (a ?x)}","#{... ?x} #{... ?y}")), &["(app/in #{(a 1) (b 2)})"]).await.unwrap_or_else(|e| println!("## two-orders FAILED {e}"));
    run("spread-in-part-opt-elem", &(rule("#{... {:a ?x :b (option _)}}","#{... ?x}")), &["(app/in #{{:a 1 :b 2} {:a 3}})"]).await.unwrap_or_else(|e| println!("## spread-in-part-opt-elem FAILED {e}"));
    run("opt-runs-in-part", &(rule("(w {:a (option (g ?x)) ... _})","?x")), &["(app/in (w {:b 1}))", "(app/in (w {:a (g 1)}))"]).await.unwrap_or_else(|e| println!("## opt-runs-in-part FAILED {e}"));
    run("opt-set-spread-of-one", &(rule("{:a (option ?x) ... _}","#{... ?x} ")), &["(app/in {:b 1})", "(app/in {:a 1})"]).await.unwrap_or_else(|e| println!("## opt-set-spread-of-one FAILED {e}"));
    Ok(())
}
async fn data(label: &str, rule: &str) -> Result<()> {
    use dialog_notation::{Analyzer, apply, check};
    use dialog_peer::helpers::test_repo;
    let base = r#"(claim (:o/in any) :app.o/in) (claim (:o/out any) :app.o/out)
(assert (o:1 :o/in #{{:a 1 :b 2} {:a 3}}))
(assert (o:2 :o/in #{{:a 1 :b 2}}))
(assert (o:3 :o/in [{:a 1 :b 2} {:a 3}]))
(assert (o:4 :o/in {:b 1}))
(assert (o:5 :o/in {:a 1 :b 1}))
(assert (o:6 :o/in #{["k" 1] ["k" 2]}))
(assert (o:7 :o/in #{["k" 1] ["j" 2]}))"#;
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let mut analyzer = Analyzer::new()?;
    for text in [base, rule, "(select (?o :o/out ?x))"] {
        let checked = check(&mut analyzer, text);
        if let Some(refused) = checked.refusals().next() {
            println!("@@ {label}: REFUSED {}", refused.message);
            return Ok(());
        }
        let applied = apply(&branch, &checked, &operator).await?;
        for form in applied.answers.forms {
            match form.answered { Ok(rows) => { for r in rows.iter() { println!("@@ {label}: {r}"); } } Err(e) => println!("@@ {label}: ERR {e}") }
        }
    }
    Ok(())
}
#[tokio::test]
async fn data_rules() -> Result<()> {
    let r = |p: &str, t: &str, x: &str| format!("(deduce {{:when #{{(?o :o/in {p}) {x}}} :assert #{{(?o :o/out {t})}}}})");
    data("d-opt-part", &r(r#"#{... {:a ?x :b (option ?y)}}"#, r#"#{... [?x ?y]}"#, r#""#)).await.unwrap_or_else(|e| println!("@@ d-opt-part FAILED {e}"));
    data("d-opt-part-x", &r(r#"#{... {:a ?x :b (option ?y)}}"#, r#"#{... ?x}"#, r#""#)).await.unwrap_or_else(|e| println!("@@ d-opt-part-x FAILED {e}"));
    data("d-opt-list", &r(r#"[... {:a ?x :b (option ?y)}]"#, r#"[... [?x ?y]]"#, r#""#)).await.unwrap_or_else(|e| println!("@@ d-opt-list FAILED {e}"));
    data("d-opt-list-x", &r(r#"[... {:a ?x :b (option ?y)}]"#, r#"[... ?x]"#, r#""#)).await.unwrap_or_else(|e| println!("@@ d-opt-list-x FAILED {e}"));
    data("d-opt-shown", &r(r#"{:a (option ?x) :b ?y}"#, r#"?x"#, r#""#)).await.unwrap_or_else(|e| println!("@@ d-opt-shown FAILED {e}"));
    data("d-opt-shown-rec", &r(r#"{:a (option ?x) :b ?y}"#, r#"[?x ?y]"#, r#""#)).await.unwrap_or_else(|e| println!("@@ d-opt-shown-rec FAILED {e}"));
    data("d-opt-twice", &r(r#"{:a (option ?x) :b ?x}"#, r#"?x"#, r#""#)).await.unwrap_or_else(|e| println!("@@ d-opt-twice FAILED {e}"));
    data("d-opt-eq", &r(r#"{:a (option ?x) :b ?y}"#, r#"?y"#, r#"(?x = 1)"#)).await.unwrap_or_else(|e| println!("@@ d-opt-eq FAILED {e}"));
    data("d-map-dup", &r(r#"#{... [?k ?v]}"#, r#"{... {?k ?v}}"#, r#""#)).await.unwrap_or_else(|e| println!("@@ d-map-dup FAILED {e}"));
    data("d-rest-order", &r(r#"#{... ?r}"#, r#"[... ?r]"#, r#""#)).await.unwrap_or_else(|e| println!("@@ d-rest-order FAILED {e}"));
    data("d-rest-member", &r(r#"#{... ?r}"#, r#"?r"#, r#""#)).await.unwrap_or_else(|e| println!("@@ d-rest-member FAILED {e}"));
    Ok(())
}
