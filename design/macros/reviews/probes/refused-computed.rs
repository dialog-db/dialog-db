//! A part compared with a value that no premise writes out: computed, counted,
//! or passed on by another rule, in `when` and under `unless`.
use anyhow::Result;
use dialog_notation::syntax_rules::{Eval, Rules};
use dialog_notation::{Syntax, read};
use dialog_peer::helpers::test_session_with_peer;

fn tree(t: &str) -> Result<Syntax> { Ok(Syntax::try_from(&read(t)?[0])?) }

#[dialog_common::test]
async fn computed() -> Result<()> {
    let (op, _p) = test_session_with_peer().await;
    let args = ["2 [7 8]", "3 [7 8]", "1 [7]", "0 []", "7 [7 8]", "[7 8] [7 8]", "\"s\" [7 8]"];
    let own = "(claim (:my/count any) :my.form/count)(claim (:my/part* any) :my.form/part)(deduce (?f :my/count ?n) (?f :syntax/form `(app/a _ [... ?ps])) (?ps collection/count ?n))(deduce (?f :my/part* ?p) (?f :syntax/form `(app/a _ [?p ... _])))";
    for (own, bind) in [("", "({:of 1 :with 1} math/sum ?z)"), ("", "(\"ab\" text/length ?z)"), ("", "(?ys collection/count ?z)"), ("", "(?ys collection/count ?n) (?z = ?n)"), ("", "(?ys collection/count ?n) ({:of ?n :with 1} math/sum ?z)"), (own, "(?f :my/count ?z)"), (own, "(?f :my/part* ?z)"), ("", "({:of 1 :with 1} math/sum ?w) (?z = ?w)"), ("", "({:of 1 :with 1} math/sum ?w) (?w = ?z)"), ("", "(?ys collection/member ?z) ({:of ?z :with 1} math/sum ?q)"), ("", "(?ys collection/member ?z) (?z > 0)"), ("", "(?ys collection/count ?n) (?n > 0) (?z = 2)"), ("", "(?z = 2) ({:of ?z :with 1} math/sum ?q)"), ("", "(?x = ?z) ({:of 1 :with 1} math/sum ?q)"), ("", "({:of 1 :with 1} math/sum ?w) (?v = ?w) (?z = ?v)"), ("", "(?ys collection/member ?z)"), ("", "(?z = 1) ({:of ?z :with 1} math/sum ?w)")] {
        let z = "?z";
        for op_ in ["=", ">", "<"] { for (one, two) in [("?x", z), (z, "?x")] { for how in ["when", "unless"] { for eval in [Eval::Inverted, Eval::Engine] {
            let test = format!("({one} {op_} {two})");
            let test = if how == "when" { test } else { format!("(unless {test})") };
            let text = format!("{own}(deduce (?f :syntax/expansion* `(app/yes)) (?f :syntax/form `(app/a ?x [... ?ys])) {bind} {test})");
            let said = match Rules::read_by(&text, eval) {
                Err(e) => format!("REFUSED {}", e.to_string().replace('\n', " ").chars().rev().take(90).collect::<String>().chars().rev().collect::<String>()),
                Ok(rules) => { let mut yes = vec![]; for a in args { if let Ok(mut m) = rules.expand(&[tree(&format!("(app/a {a})"))?], &op).await && let Ok(e) = m.remove(0) && e.forms.iter().any(|f| f.to_string().contains("yes")) { yes.push(a); } } format!("{yes:?}") }
            };
            println!("%%{bind} {test}\t{eval:?}\t{said}");
        }}}}
    }
    Ok(())
}
