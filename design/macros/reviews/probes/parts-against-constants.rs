//! `unless` beside a part a form may leave out, by both evaluators.
use anyhow::Result;
use dialog_notation::syntax_rules::{Eval, Rules};
use dialog_notation::{Syntax, read};
use dialog_peer::helpers::test_session_with_peer;

fn tree(t: &str) -> Result<Syntax> { Ok(Syntax::try_from(&read(t)?[0])?) }

#[dialog_common::test]
async fn left_out() -> Result<()> {
    let (op, _p) = test_session_with_peer().await;
    let skips = "(claim (:app/skips* any) :app.form/skips)(deduce (?f :app/skips* ?s) (?f :syntax/form `(app/in ?_a ?_b {:skip ?s ... _})))";
    let rule = |form: &str, rest: &str| format!("(deduce (?f :syntax/expansion* `(app/out :taken)) (?f :syntax/form `{form}) {rest})");
    let one = "(app/in {:a (option ?x) ... _} ?b)";
    let forms = vec!["(app/in {:a 1} 1)", "(app/in {:a 1} 2)", "(app/in {} 1)", "(app/in {} (foo 1))", "(app/in {:a 1} (foo 1))", "(app/in {:a 1} (foo 2))", "(app/in {} :k)", "(app/in {:a :k} 1)", "(app/in {:a 1 :c 1} 1)", "(app/in {:c 1} 1)", "(app/in {:a 1 :c 2} 1)"];
    let two = "(app/in {:a (option ?x) :c (option ?y) ... _} ?b)";
    let cases: Vec<(&str, String)> = vec![
        ("none", rule(one, "")),
        ("unless equal", rule(one, "(unless (?x = 1))")),
        ("unless equal b", rule(one, "(unless (?x = ?b))")),
        ("equal b", rule(one, "(?x = ?b)")),
        ("unless form names it", rule(one, "(unless (?b :syntax/form `(foo ?x)))")),
        ("form names it", rule(one, "(?b :syntax/form `(foo ?x))")),
        ("unless form other", rule(one, "(unless (?b :syntax/form `(foo ?z)))")),
        ("unless keyword", rule(one, "(unless (keyword ?x))")),
        ("keyword", rule(one, "(keyword ?x)")),
        ("unless parts of it", rule(one, "(unless (?x :syntax/form `(foo ?z)))")),
        ("parts of it", rule(one, "(?x :syntax/form `(foo ?z))")),
        ("two equal", rule(two, "(?x = ?y)")),
        ("two unless equal", rule(two, "(unless (?x = ?y))")),
        ("two unless one", rule(two, "(unless (?y = 1))")),
        ("two unless each", rule(two, "(unless (?x = 1)) (unless (?y = 1))")),
        ("own premise", format!("{skips}{}", rule(one, "(unless (?f :app/skips* ?x))"))),
        ("expands unless", format!("(deduce (?f :syntax/expansion* `(app/out ... ?r)) (?f :syntax/form `(app/in {{:a (option ?x) ... ?r}} ?b)) (unless (?x = 1)))")),
        ("warning unless", "(deduce (?f :syntax/warning* \"no a\") (?f :syntax/form `(app/in {:a (option ?x) ... _} ?b)) (unless (?x = 1)))".into()),
    ];
    for (name, text) in &cases {
        let mut seen: Vec<Vec<String>> = vec![];
        for eval in [Eval::Inverted, Eval::Engine] {
            let rules = match Rules::read_by(text, eval) { Ok(r) => r, Err(e) => { seen.push(vec![format!("REFUSED {}", e.to_string().chars().take(230).collect::<String>())]); continue } };
            let mut row = vec![];
            for f in &forms {
                row.push(match rules.expand(std::slice::from_ref(&tree(f)?), &op).await { Err(e) => format!("ROUND {e}"), Ok(mut m) => match m.remove(0) { Err(e) => format!("ERR {e}"), Ok(e) => format!("{}{}", e.forms.iter().map(|f| f.to_string()).collect::<Vec<_>>().join("|"), if e.warnings.is_empty() { "" } else { " W" }) } }.chars().take(120).collect());
            }
            seen.push(row);
        }
        if seen[0].len() == 1 { println!("%% {name}: {:?} / {:?}", seen[0].first(), seen[1].first()); continue }
        println!("%% {name}: taken {:?}", forms.iter().zip(&seen[0]).filter(|(_, s)| s.contains("out") || s.contains("XX")).map(|(f, _)| *f).collect::<Vec<_>>());
        if seen[1].len() > 1 { for ((f, a), b) in forms.iter().zip(&seen[0]).zip(&seen[1]) { if a != b { println!("%%    DIFF {f}: inverted {a} engine {b}"); } } }
    }
    Ok(())
}

#[dialog_common::test]
async fn third_merge() -> Result<()> {
    let (op, _p) = test_session_with_peer().await;
    let r = |out: &str, form: &str, rest: &str| format!("(deduce (?f :syntax/expansion* `{out}) (?f :syntax/form `{form}) {rest})");
    let cases: Vec<(&str, String, Vec<&str>)> = vec![
("part (?x = `1)", r("(app/yes)", "(app/a ?x)", "(?x = `1)"), vec!["(app/a 1)", "(app/a 2)", "(app/a :k)", "(app/a \"s\")", "(app/a 1.0)", "(app/a (foo 1))", "(app/a [1])"]),
        ("part (unless (?x = `1))", r("(app/yes)", "(app/a ?x)", "(unless (?x = `1))"), vec!["(app/a 1)", "(app/a 2)", "(app/a :k)", "(app/a \"s\")", "(app/a 1.0)", "(app/a (foo 1))", "(app/a [1])"]),
        ("part (?x = `:k)", r("(app/yes)", "(app/a ?x)", "(?x = `:k)"), vec!["(app/a 1)", "(app/a 2)", "(app/a :k)", "(app/a \"s\")", "(app/a 1.0)", "(app/a (foo 1))", "(app/a [1])"]),
        ("part (unless (?x = `:k))", r("(app/yes)", "(app/a ?x)", "(unless (?x = `:k))"), vec!["(app/a 1)", "(app/a 2)", "(app/a :k)", "(app/a \"s\")", "(app/a 1.0)", "(app/a (foo 1))", "(app/a [1])"]),
        ("part (?x = `\"s\")", r("(app/yes)", "(app/a ?x)", "(?x = `\"s\")"), vec!["(app/a 1)", "(app/a 2)", "(app/a :k)", "(app/a \"s\")", "(app/a 1.0)", "(app/a (foo 1))", "(app/a [1])"]),
        ("part (unless (?x = `\"s\"))", r("(app/yes)", "(app/a ?x)", "(unless (?x = `\"s\"))"), vec!["(app/a 1)", "(app/a 2)", "(app/a :k)", "(app/a \"s\")", "(app/a 1.0)", "(app/a (foo 1))", "(app/a [1])"]),
        ("part (?x = `(foo 1))", r("(app/yes)", "(app/a ?x)", "(?x = `(foo 1))"), vec!["(app/a 1)", "(app/a 2)", "(app/a :k)", "(app/a \"s\")", "(app/a 1.0)", "(app/a (foo 1))", "(app/a [1])"]),
        ("part (unless (?x = `(foo 1)))", r("(app/yes)", "(app/a ?x)", "(unless (?x = `(foo 1)))"), vec!["(app/a 1)", "(app/a 2)", "(app/a :k)", "(app/a \"s\")", "(app/a 1.0)", "(app/a (foo 1))", "(app/a [1])"]),
        ("part (?x = `[1])", r("(app/yes)", "(app/a ?x)", "(?x = `[1])"), vec!["(app/a 1)", "(app/a 2)", "(app/a :k)", "(app/a \"s\")", "(app/a 1.0)", "(app/a (foo 1))", "(app/a [1])"]),
        ("part (unless (?x = `[1]))", r("(app/yes)", "(app/a ?x)", "(unless (?x = `[1]))"), vec!["(app/a 1)", "(app/a 2)", "(app/a :k)", "(app/a \"s\")", "(app/a 1.0)", "(app/a (foo 1))", "(app/a [1])"]),
        ("part (integer ?x) (?x > 1)", r("(app/yes)", "(app/a ?x)", "(integer ?x) (?x > 1)"), vec!["(app/a 1)", "(app/a 2)", "(app/a :k)", "(app/a \"s\")", "(app/a 1.0)", "(app/a (foo 1))", "(app/a [1])"]),
        ("part (integer ?x) (?x = 1)", r("(app/yes)", "(app/a ?x)", "(integer ?x) (?x = 1)"), vec!["(app/a 1)", "(app/a 2)", "(app/a :k)", "(app/a \"s\")", "(app/a 1.0)", "(app/a (foo 1))", "(app/a [1])"]),
        ("part ({:of ?x :with 1} math/sum ?y)", r("(app/yes)", "(app/a ?x)", "({:of ?x :with 1} math/sum ?y)"), vec!["(app/a 1)", "(app/a 2)", "(app/a :k)", "(app/a \"s\")", "(app/a 1.0)", "(app/a (foo 1))", "(app/a [1])"]),
        ("part ({:of ?x :with 1} math/sum 2)", r("(app/yes)", "(app/a ?x)", "({:of ?x :with 1} math/sum 2)"), vec!["(app/a 1)", "(app/a 2)", "(app/a :k)", "(app/a \"s\")", "(app/a 1.0)", "(app/a (foo 1))", "(app/a [1])"]),
        ("member `1", r("(app/yes)", "(app/a [... ?xs])", "(?xs collection/member `1)"), vec!["(app/a [1])", "(app/a [2 :k 1])", "(app/a [2])"]),
        ("member `:k", r("(app/yes)", "(app/a [... ?xs])", "(?xs collection/member `:k)"), vec!["(app/a [1])", "(app/a [2 :k 1])", "(app/a [2])"]),
        ("member 1", r("(app/yes)", "(app/a [... ?xs])", "(?xs collection/member 1)"), vec!["(app/a [1])", "(app/a [2 :k 1])", "(app/a [2])"]),
    ];
    for (name, text, forms) in &cases {
        let mut out = vec![];
        for eval in [Eval::Inverted, Eval::Engine] {
            let rules = match Rules::read_by(text, eval) { Ok(r) => r, Err(e) => { out.push(vec![format!("REFUSED {}", e.to_string().chars().take(260).collect::<String>())]); continue } };
            let mut row = vec![];
            for f in forms {
                let t = match tree(f) { Ok(t) => t, Err(e) => { row.push(format!("NO TREE {e}")); continue } };
                row.push(match rules.expand(std::slice::from_ref(&t), &op).await { Err(e) => format!("ROUND {e}"), Ok(mut m) => match m.remove(0) { Err(e) => format!("ERR {e}"), Ok(e) => e.forms.iter().map(|f| format!("{f}")).collect::<Vec<_>>().join(" | ") } }.chars().take(150).collect());
            }
            out.push(row);
        }
        if out[0] == out[1] { println!("## {name} SAME {:?}", if out[0].len() == forms.len() { forms.iter().zip(&out[0]).filter(|(_, b)| !b.starts_with("ERR nothing")).map(|(a, b)| format!("{a} -> {b}")).collect::<Vec<_>>() } else { out[0].clone() }); }
        else { println!("## {name} DIFF {forms:?}\n##    inv {:?}\n##    eng {:?}", out[0], out[1]); }
    }
    Ok(())
}
