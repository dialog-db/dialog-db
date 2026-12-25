//! Premises beside a pattern, one line a rule and a form, to compare two
//! heads: what worked and is now refused, and what is accepted and never holds.
use anyhow::Result;
use dialog_notation::syntax_rules::{Eval, Rules};
use dialog_notation::{Syntax, read};
use dialog_peer::helpers::test_session_with_peer;

fn tree(t: &str) -> Result<Syntax> { Ok(Syntax::try_from(&read(t)?[0])?) }

#[dialog_common::test]
async fn battery() -> Result<()> {
    let (op, _p) = test_session_with_peer().await;
    let args = ["1", "2", "4.5", ":k", "\"s\"", "true", "(foo 1)", "[1]", "[]", "[1 2]", "[2 :k 1]", "#{1}", "#{1 2}", "{:k 1}", "0 {:k 1}", "1 1", "1 2", ":k :k", "[1] 1", "[[1 2]]", "1 (foo 1)", "t:1", "name", "'(foo 1)", ":n/x"];
    let patterns = ["(app/a ?x)", "(app/a ?x ?y)", "(app/a [... ?x])", "(app/a [?x ... ?y])", "(app/a #{... ?x})", "(app/a ... ?x)", "(app/a 0 {?x ?y})", "(app/a {:k ?x})", "(app/a [... (foo ?x)])", "(app/a (?x ?y))"];
    let premises = ["(?x = 1)", "(?x = \"s\")", "(?x = :k)", "(?x = :n/x)", "(?x = t:1)", "(?x = name)", "(?x = `name)", "(?x = '(foo 1))", "(?x = `(foo 1))", "(?x = `(foo ?z))", "(?x = [1])", "(?x = `[1])", "(?x = [])", "(?x = #{1})", "(?x = `#{1})", "(?x = {:k 1})", "(?x = `{:k 1})", "(?x = [?a ... _])", "(?x = `[?a ... _])", "(?x = [?a ?b])", "(?x = `[... ?a])", "(?x = {:k ?a})", "(?x = `{:k ?a})",
        "(?x = ?y)", "(?y = ?x)", "(?x = ?x)", "(?x > 1)", "(?x >= 1)", "(1 < ?x)", "(?x < ?y)", "(?x != 1)", "(?x = _)", "(?z = 1) (?x = ?z)", "(?z = ?x) (?z = 1)", "(?z = ?x)", "(?z = `(bar ?x))", "(?x collection/member 1)", "(?x collection/member ?m)", "(?x collection/member _)", "(?x collection/member ?m) (?m = 1)", "(?x collection/member ?m) (?m = `(foo ?w))", "(?x collection/member ?m) (integer ?m)", "(?x collection/member `(foo ?w))", "(?x collection/count ?n)", "(?x collection/count 2)", "(?x collection/count ?n) (?n > 1)", "(?x collection/count ?n) (?n = 1)", "(?x collection/first ?m)", "(?x collection/first 1)", "(?x collection/entry ?e)", "(?x collection/length ?n)", "({:of ?x :with 1} math/sum ?r)", "({:of ?x :with 1} math/sum 2)", "(?x text/length ?n)", "(?x text/uppercase ?n)", "(integer ?x)", "(float ?x)", "(keyword ?x)", "(symbol ?x)", "(list ?x)", "(set ?x)", "(map ?x)", "(text ?x)", "(boolean ?x)", "(entity ?x)", "(any ?x)", "(?x : integer)"];
    let own = "(claim (:my/part* any) :my.form/part)(claim (:my/count any) :my.form/count)";
    let mut texts: Vec<(String, String)> = vec![];
    for form in patterns { for premise in premises { for (how, rest) in [("", premise.to_string()), ("unless ", premise.rsplit_once(") (").map_or(format!("(unless {premise})"), |(a, b)| format!("{a}) (unless ({b})")))] {
        texts.push((format!("{form} {how}{premise}"), format!("(deduce (?f :syntax/expansion* `(app/yes)) (?f :syntax/form `{form}) {rest})")));
    }}}
    for premise in premises { for how in ["", "unless "] {
        let rest = if how.is_empty() { premise.to_string() } else { format!("(unless {premise})") };
        if !how.is_empty() && premise.contains(") (") { continue }
        for (l, r) in [("passed part", "(deduce (?f :my/part* ?p) (?f :syntax/form `(app/a ?p)))"), ("passed member", "(deduce (?f :my/part* ?p) (?f :syntax/form `(app/a [... ?ps])) (?ps collection/member ?p))"), ("passed constant", "(deduce (?f :my/part* 1) (?f :syntax/form `(app/a ?p)))"), ("passed record", "(deduce (?f :my/part* {:k ?p}) (?f :syntax/form `(app/a ?p)))"), ("passed count", "(deduce (?f :my/part* ?n) (?f :syntax/form `(app/a [... ?ps])) (?ps collection/count ?n))")] {
            texts.push((format!("{l} {how}{premise}"), format!("{own}{r}(deduce (?f :syntax/expansion* `(app/yes)) (?f :syntax/form `(app/a ... _)) (?f :my/part* ?x) {rest})")));
        }
    }}
    for (name, text) in &texts { for eval in [Eval::Inverted, Eval::Engine] {
        let said = match Rules::read_by(text, eval) {
            Err(e) => format!("REFUSED {}", e.to_string().replace('\n', " ").chars().rev().take(110).collect::<String>().chars().rev().collect::<String>()),
            Ok(rules) => {
                let mut yes = vec![];
                for a in args { if let Ok(mut m) = rules.expand(&[tree(&format!("(app/a {a})"))?], &op).await && let Ok(e) = m.remove(0) && e.forms.iter().any(|f| f.to_string().contains("yes")) { yes.push(a); } }
                format!("{yes:?}")
            }
        };
        let told = Rules::read_by(text, eval).ok().and_then(|r| r.told().last().map(ToString::to_string)).unwrap_or_default(); println!("%%{name}\t{eval:?}\t{said}\t{told}\t{text}");
    }}
    Ok(())
}
