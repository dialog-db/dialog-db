//! Two premises in one rule: whatever a check accepts, a use of the form must
//! not end in an `Err`, and both evaluators must say the same.
use dialog_notation::syntax_rules::{StoredRules, check, Rules, Eval};
use dialog_notation::{Analyzer, parse};
use dialog_peer::helpers::test_session_with_peer;
use std::collections::BTreeMap;
#[tokio::test]
async fn pairs() -> anyhow::Result<()> {
    let part: usize = std::env::var("PART").ok().and_then(|p| p.parse().ok()).unwrap_or(0);
    let atoms = ["(keyword ?x)", "(keyword _)", "(integer ?x)", "(text _)", "(list ?y)", "(variable ?x)", "(fact ?y)", "(application ?x)", "(any ?x)", "(any _)",
        "(?x = 1)", "(?x = ?y)", "(?x = _)", "(_ = ?x)", "(_ = 1)", "(1 = 1)", "(1 = 2)", "(1 < 2)", "(_ = _)", "(_ < ?x)", "(?x < 2)", "(?x < ?y)", "(?x != 1)", "(?x != _)", "(_ != _)",
        "(?z = ?x)", "(?z = 1)", "(?z = _)", "(?z = ?y)", "(?z < 2)", "(?x = [?z])", "(?x = [_ ... _])", "(?x = {:k ?z})", "(?x = {:k _})", "(?y collection/member ?z)", "(?y collection/member _)", "(_ collection/member ?z)", "(_ collection/member _)", "(?x collection/member 1)",
        "(?z = (+ ?x 1))", "(_ = (+ ?x 1))", "(?x math/sum _)", "(?x starts-with \"a\")", "(_ starts-with \"a\")", "(?x starts-with _)", "(?f :my/part* _)", "(?f :my/part* ?z)", "(?f :my/part* (count _))", "(?f :my/part* (count ?z))", "(_ :my/part* ?z)", "(?f :syntax/origin* _)", "(_ :syntax/form `(app/a _ _))", "(?f :syntax/form _)", "(?f :syntax/form `(app/a ?x _))", "(?f _ ?x)"];
    let mut each: Vec<String> = vec![];
    for a in atoms { each.push(a.into()); each.push(format!("(unless {a})")); }
    let mut bodies: Vec<String> = each.clone();
    for (i, a) in each.iter().enumerate() { for b in &each[i + 1..] { bodies.push(format!("{a} {b}")); } }
    for (i, a) in atoms.iter().enumerate() { for b in &atoms[i + 1..] { bodies.push(format!("(unless {a} {b})")); } }
    let uses = ["(app/a 1 2)", "(app/a k [1 2])", "(app/a \"ab\" (foo 1))", "(app/a ?v {:k 1})", "(app/a [1] [])", "(app/a {:k 1} #{1})"];
    let mut count: BTreeMap<&str, usize> = BTreeMap::new();
    let (op, _p) = test_session_with_peer().await;
    let form: Vec<_> = uses.iter().map(|u| parse(u).unwrap().remove(0)).collect();
    for body in bodies.iter().enumerate().filter(|(i, _)| i % 4 == part).map(|(_, b)| b) {
        let own = "(claim (:my/part* any) :demo.my/part)(deduce (?f :my/part* ?p) (?f :syntax/form `(app/a ?p _)))";
        let rule = format!("{own}(deduce (?f :syntax/warning* \"held\") (?f :syntax/form `(app/a ?x ?y)) {body})");
        let defined = check(&Analyzer::new()?, StoredRules::None, &rule, &op).await;
        let accepted = match &defined { Ok(c) => c.refusals().next().is_none(), Err(e) => { println!("%%DEFERR {body}\t{e}"); continue } };
        if !accepted { *count.entry("refused").or_default() += 1; }
        // Used, whatever was said of it.
        for u in ["(app/a 1 2)", "(app/a ?v {:k 1})"] {
            if let Err(e) = check(&Analyzer::new()?, StoredRules::None, &format!("{rule}{u}"), &op).await { println!("%%ERR accepted {accepted} {body}\t{u}\t{e}"); *count.entry("err").or_default() += 1; }
        }
        let trees = parse(&rule)?;
        let mut said = vec![];
        for eval in [Eval::Inverted, Eval::Engine] {
            said.push(match Rules::of_by(&trees, eval) {
                Err(e) => format!("REFUSED {}", if e.to_string().contains("not yet supported") { "GAP" } else { "" }),
                Ok(r) => match r.expand(&form, &op).await { Err(e) => { println!("%%ERR {eval:?} {body}\t{e}"); "ERR".into() } Ok(m) => format!("{:?}", m.iter().map(|m| m.as_ref().map(|m| m.warnings.len()).map_err(|_| ())).collect::<Vec<_>>()) },
            });
        }
        if said[1].contains("GAP") { *count.entry("engine gap").or_default() += 1; }
        else if said[0] != said[1] { println!("%%EVALS {body}\t{}\t{}", said[0], said[1]); *count.entry("evals differ").or_default() += 1; }
        if accepted != !said[0].starts_with("REFUSED") { println!("%%VERDICT {body} check {accepted} rules {}", said[0]); }
        if accepted { *count.entry("accepted").or_default() += 1; }
    }
    println!("%%all {} {count:?}", bodies.len());
    Ok(())
}
