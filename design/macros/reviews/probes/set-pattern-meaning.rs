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
    run("opt-in-part", &(rule("#{... {:a ?x :b (option ?y)}}","#{... [?x ?y]}")), &["(app/in #{{:a 1 :b 2} {:a 3}})", "(app/in #{{:a 3} {:a 1 :b 2}})", "(app/in #{{:a 1 :b 2}})", "(app/in #{{:a 1}})"]).await.unwrap_or_else(|e| println!("## opt-in-part FAILED {e}"));
    run("opt-in-part-y", &(rule("#{... {:a ?x :b (option ?y)}}","#{... ?x} #{... ?y}")), &["(app/in #{{:a 1 :b 2} {:a 3}})", "(app/in #{{:a 1} {:a 3 :b 5} {:a 4 :b 6}})"]).await.unwrap_or_else(|e| println!("## opt-in-part-y FAILED {e}"));
    run("opt-in-list-part", &(rule("[... {:a ?x :b (option ?y)}]","[... [?x ?y]]")), &["(app/in [{:a 3} {:a 1 :b 2}])", "(app/in [{:a 3} {:a 1 :b 2} {:a 4 :b 9} {:a 5}])"]).await.unwrap_or_else(|e| println!("## opt-in-list-part FAILED {e}"));
    run("opt-var-shown", &(rule("{:a (option ?x) ... _}","?x")), &["(app/in {:b 1})", "(app/in {:a 2})"]).await.unwrap_or_else(|e| println!("## opt-var-shown FAILED {e}"));
    run("opt-var-spread", &(rule("{:a (option [... ?x]) ... _}","[... ?x]")), &["(app/in {:b 1})", "(app/in {:a [2 1]})"]).await.unwrap_or_else(|e| println!("## opt-var-spread FAILED {e}"));
    run("opt-var-premise", &(r("{:a (option ?x) ... _}",":t","(?x = 1)")), &["(app/in {:b 1})", "(app/in {:a 1})", "(app/in {:a 2})"]).await.unwrap_or_else(|e| println!("## opt-var-premise FAILED {e}"));
    run("opt-var-twice", &(rule("{:a (option ?x) :b ?x}","?x")), &["(app/in {:b 1})", "(app/in {:a 1 :b 1})", "(app/in {:a 2 :b 1})"]).await.unwrap_or_else(|e| println!("## opt-var-twice FAILED {e}"));
    run("opt-unless", &(r("{:a (option ?x) ... _}",":t","(unless (?x = 1))")), &["(app/in {:b 1})", "(app/in {:a 1})", "(app/in {:a 2})"]).await.unwrap_or_else(|e| println!("## opt-unless FAILED {e}"));
    run("map-dup", &(rule("#{... (kv ?k ?v)}","{... {?k ?v}}")), &["(app/in #{(kv :a 1) (kv :a 2)})", "(app/in #{(kv :a 2) (kv :a 1)})", "(app/in #{(kv :a 2) (kv :b 1)})"]).await.unwrap_or_else(|e| println!("## map-dup FAILED {e}"));
    run("map-dup2", &(rule("#{... (kv ?k ?v)}","{?k ?v ...}")), &["(app/in #{(kv :a 1) (kv :a 2)})"]).await.unwrap_or_else(|e| println!("## map-dup2 FAILED {e}"));
    run("order", &(rule("#{... ?r}","[... ?r]")), &["(app/in #{-1 300 2 10 \"b\" \"a\" :k 1.5 (f 1) [1] {:a 1} true todo:1 #{2} ?v x (f 0) -7})", "(app/in #{-7 (f 0) x ?v #{2} todo:1 true {:a 1} [1] (f 1) 1.5 :k \"a\" \"b\" 10 2 300 -1})"]).await.unwrap_or_else(|e| println!("## order FAILED {e}"));
    run("order-call", &(rule("#{... ?r}","... ?r")), &["(app/in #{(g 1) (f 2) (f -1 k: 2) (f 10)})", "(app/in #{(f 10) (f -1 k: 2) (f 2) (g 1)})"]).await.unwrap_or_else(|e| println!("## order-call FAILED {e}"));
    run("inner-ordered", &(rule("#{... (a ?a)}","#{... [... ?a]}")), &["(app/in #{(a 1) (a 2)})", "(app/in #{(a 2) (a 1)})"]).await.unwrap_or_else(|e| println!("## inner-ordered FAILED {e}"));
    run("nested", &(rule("#{... (g ?n #{... (a ?x)})}","#{... [?n #{... ?x}]}")), &["(app/in #{(g 1 #{(a 1) (a 2)}) (g 2 #{})})"]).await.unwrap_or_else(|e| println!("## nested FAILED {e}"));
    run("rest-twice", &(rule("#{... ?r} #{... ?r}","?r")), &["(app/in #{1 2} #{2 1})", "(app/in #{1 2} #{1})"]).await.unwrap_or_else(|e| println!("## rest-twice FAILED {e}"));
    run("rest-and-whole", &(rule("?r #{... ?r}","?r")), &["(app/in #{1 2} #{2 1})"]).await.unwrap_or_else(|e| println!("## rest-and-whole FAILED {e}"));
    run("fold-rest", &(r("#{... ?s}",":t ?a","(?s collection/member ?m) (?m = `(assert ?a))")), &["(app/in #{(assert 1)})", "(app/in #{})"]).await.unwrap_or_else(|e| println!("## fold-rest FAILED {e}"));
    run("fold-deep", &(r("#{... ?s}","[... ?a]","(?s collection/member ?m) (?m = `(assert ... ?a))")), &["(app/in #{(assert 1 2)})"]).await.unwrap_or_else(|e| println!("## fold-deep FAILED {e}"));
    run("fold-deep2", &(r("#{... ?s}","#{... ?a}","(?s collection/member ?m) (?m = `(assert #{... (x ?a)}))")), &["(app/in #{(assert #{(x 1) (x 2)})})"]).await.unwrap_or_else(|e| println!("## fold-deep2 FAILED {e}"));
    run("fold-two", &(r("#{... ?s}","?a ?b","(?s collection/member ?m) (?m = `(assert ?a ?b))")), &["(app/in #{(assert 1 2)})"]).await.unwrap_or_else(|e| println!("## fold-two FAILED {e}"));
    run("fold-join", &(r("?a #{... ?s}","?a","(?s collection/member ?m) (?m = `(assert ?a))")), &["(app/in 1 #{(assert 1) (assert 2)})", "(app/in 3 #{(assert 1)})"]).await.unwrap_or_else(|e| println!("## fold-join FAILED {e}"));
    run("fold-same", &(r("#{... ?s}","?a","(?s collection/member ?m) (?m = `(assert ?a ?a))")), &["(app/in #{(assert 1 1) (assert 1 2)})"]).await.unwrap_or_else(|e| println!("## fold-same FAILED {e}"));
    run("fold-const", &(r("#{(assert 1) ... ?s}","?a","(?s collection/member ?m) (?m = `(assert ?a))")), &["(app/in #{(assert 1) (assert 2)})", "(app/in #{(assert 1)})"]).await.unwrap_or_else(|e| println!("## fold-const FAILED {e}"));
    run("fold-opt", &(r("{:e (option #{... ?s}) ... _}","?a","(?s collection/member ?m) (?m = `(assert ?a))")), &["(app/in {:e #{(assert 1)}})", "(app/in {:b 1})"]).await.unwrap_or_else(|e| println!("## fold-opt FAILED {e}"));
    run("member-only", &(r("#{... ?s}","?m","(?s collection/member ?m)")), &["(app/in #{1})"]).await.unwrap_or_else(|e| println!("## member-only FAILED {e}"));
    run("two-parts-one-key", &(rule("#{... {:a ?x ... _} ... {:b ?y ... _}}","#{... ?x}")), &["(app/in #{{:a 1}})"]).await.unwrap_or_else(|e| println!("## two-parts-one-key FAILED {e}"));
    run("ordinary-in-text", &("(claim (:app/z any) :demo.app/z) (claim (:app/y* any) :demo.app/y) (deduce (?x :app/y* ?a) (?x :app/z [... (p ?a)]))".to_string()+&rule("1","2")), &["(app/in 1)"]).await.unwrap_or_else(|e| println!("## ordinary-in-text FAILED {e}"));
    run("quoted-option", &(rule("{:a '(option x)}",":t")), &["(app/in {:a (option x)})", "(app/in {})"]).await.unwrap_or_else(|e| println!("## quoted-option FAILED {e}"));
    run("option-top-of-call", &(rule("a: (option ?x) ... _",":t")), &["(app/in)", "(app/in a: 1)", "(app/in a: 1 b: 2)"]).await.unwrap_or_else(|e| println!("## option-top-of-call FAILED {e}"));
    run("const-in-call-pat", &(rule("#{(kind 1) ... ?r}","?r")), &["(app/in #{(kind 1)})", "(app/in #{(kind 1) 1 2})"]).await.unwrap_or_else(|e| println!("## const-in-call-pat FAILED {e}"));
    Ok(())
}
