//! Tests beside a pattern in unusual places, by both evaluators.
use anyhow::Result;
use dialog_notation::syntax_rules::{Eval, Rules};
use dialog_notation::{Syntax, read};
use dialog_peer::helpers::test_session_with_peer;

fn tree(t: &str) -> Result<Syntax> { Ok(Syntax::try_from(&read(t)?[0])?) }

#[dialog_common::test]
async fn cases() -> Result<()> {
    let (op, _p) = test_session_with_peer().await;
    let _y = "(?f :syntax/expansion* `(app/yes))";
    let part = "(claim (:my/part* any) :my.form/part)(deduce (?f :my/part* ?x) (?f :syntax/form `(app/a ... ?xs)) (?xs collection/member ?x))";
    let cases: Vec<(&str, String, Vec<&str>)> = vec![
        ("member of rest", "(deduce (?f :syntax/expansion* `(app/o ?x)) (?f :syntax/form `(app/a ... ?xs)) (?xs collection/member ?x))".into(), vec!["(app/a 1 :k)", "(app/a (foo 1))"]),
        ("member of rest after", "(deduce (?f :syntax/expansion* `(app/o ?x)) (?f :syntax/form `(app/a ?y ... ?xs)) (?xs collection/member ?x))".into(), vec!["(app/a 1 :k)"]),
        ("member of list", "(deduce (?f :syntax/expansion* `(app/o ?x)) (?f :syntax/form `(app/a [... ?xs])) (?xs collection/member ?x))".into(), vec!["(app/a [1 :k])"]),
        ("member of set", "(deduce (?f :syntax/expansion* `(app/o ?x)) (?f :syntax/form `(app/a #{... ?xs})) (?xs collection/member ?x))".into(), vec!["(app/a #{1 :k})"]),
        ("member of wrapped", "(deduce (?f :syntax/expansion* `(app/o ?x)) (?f :syntax/form `(app/a #{... (foo ?xs)})) (?xs collection/member ?x))".into(), vec!["(app/a #{(foo 1) (foo :k)})"]),
        ("member of list tested", "(deduce (?f :syntax/expansion* `(app/o ?x)) (?f :syntax/form `(app/a [... ?xs])) (?xs collection/member ?x) (keyword ?x))".into(), vec!["(app/a [1 :k])"]),
        ("member of rest tested", "(deduce (?f :syntax/expansion* `(app/o ?x)) (?f :syntax/form `(app/a ... ?xs)) (?xs collection/member ?x) (keyword ?x))".into(), vec!["(app/a 1 :k)"]),
        ("said, tested, elsewhere", "(deduce (?f :syntax/expansion* `(app/o ?y)) (?f :syntax/form `(app/a ?x ?y)) (keyword ?x))".into(), vec!["(app/a :k (foo 1 @name :add))"]),
        ("said, tested itself", "(deduce (?f :syntax/expansion* `(app/o ?x)) (?f :syntax/form `(app/a ?x)) (unless (keyword ?x)))".into(), vec!["(app/a (foo 1 @name :add))"]),
        ("equality tested", "(deduce (?f :syntax/expansion* `(app/o ?x)) (?f :syntax/form `(app/a ?x)) (?z = ?x) (unless (keyword ?z)))".into(), vec!["(app/a :k)"]),
        ("key keyword", "(deduce (?f :syntax/expansion* `(app/o ?k ?v)) (?f :syntax/form `(app/a 0 {?k ?v})) (keyword ?k))".into(), vec!["(app/a 0 {:k 1})"]),
        ("key unless", "(deduce (?f :syntax/expansion* `(app/o ?k ?v)) (?f :syntax/form `(app/a 0 {?k ?v})) (unless (keyword ?k)))".into(), vec!["(app/a 0 {:k 1})"]),
        ];
    for (name, text, forms) in &cases {
        for eval in [Eval::Inverted, Eval::Engine] {
            let rules = match Rules::read_by(text, eval) { Ok(r) => r, Err(e) => { println!("%% {name:<20} {eval:?} REFUSED {}", e.to_string().chars().take(330).collect::<String>()); continue } };
            let trees = forms.iter().map(|f| tree(f)).collect::<Result<Vec<_>>>()?;
            for (f, t) in forms.iter().zip(&trees) {
                let made = rules.expand(std::slice::from_ref(t), &op).await;
                let said = match made { Err(e) => format!("ROUND ERR {e}"), Ok(mut m) => match m.remove(0) { Err(e) => format!("ERR {e}"), Ok(e) => e.forms.iter().map(|f| f.to_string()).collect::<Vec<_>>().join(" | ") } };
                println!("%% {name:<20} {eval:?} {f:<30} -> {}", said.chars().take(300).collect::<String>());
            }
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn documents() -> Result<()> {
    let (op, _p) = test_session_with_peer().await;
    let a = dialog_notation::Analyzer::new()?;
    let head = "(claim (:t/a text) :xyz.t/a)(claim (:t/b* text) :xyz.t/b)";
    let rule = "(deduce (?f :syntax/expansion* `(deduce (?x ?to ?v) (?x ?from ?v))) (?f :syntax/form `(app/copy ?from ?to)))";
    for form in ["(app/copy :t/a :t/b*)", "(app/copy :t/a :t/b* @name :copy/ab)", "(app/copy :t/a :t/b* @nmae :copy/ab)", "(app/copy :t/a :t/b* @doc \"what it is\")", "(deduce (?x :t/b* ?v) (?x :t/a ?v) @name :copy/ab)"] {
        for (who, checked) in [("syntax_rules::check", dialog_notation::syntax_rules::check(&a, &format!("{head}{rule}{form}"), &op).await?), ("check", { dialog_notation::check(&a, &format!("{head}{}{form}", rule.replace("expansion*","expansion"))) })] {
            println!("@@ {form} {who}: {} {}", checked.diagnostics().iter().map(|d| d.message.chars().take(160).collect::<String>()).collect::<Vec<_>>().join(" / "), format!("{:?}", checked.steps()).matches("copy/ab").count());
        }
    }
    Ok(())
}
