//! A premise two rules about syntax expand differently, against the same rule
//! that reads a relation two ordinary rules conclude: the meaning decided,
//! "like a concept defined twice".
use anyhow::Result;
use dialog_notation::{Analyzer, Severity, apply, syntax_rules};
use dialog_peer::helpers::{test_repo, test_session_with_peer};

const CLAIMS: &str = r#"
(claim (:todo/title text) :demo.todo/title)
(claim (:todo/done boolean) :demo.todo/done)
(claim (:todo/dropped boolean) :demo.todo/dropped)
(claim (:todo/tag* text) :demo.todo/tag)
(claim (:todo/note* text) :demo.todo/note)
(claim (:todo/rank integer) :demo.todo/rank)
(claim (:todo/size integer) :demo.todo/size)
(claim (:todo/list entity) :demo.todo/list)
(claim (:todo/found* any) :demo.todo/found)
(claim (:todo/state text) :demo.todo/state)
(claim (:todo/hits integer) :demo.todo/hits)
(claim (:todo/poke {:item entity}) :demo.todo/poke)
(claim (:todo/again {:item entity}) :demo.todo/again)
(claim (:todo/poked* text) :demo.todo/poked)
(claim (:app/name text) :demo.app/name)
(claim (:app/list {:html any}) :demo.app/list)
(claim (:h/over* boolean) :demo.h/over)
(claim (:h/val* integer) :demo.h/val)
(claim (:h/tagged* boolean) :demo.h/tagged)
(claim (:h/same* boolean) :demo.h/same)(claim (:h/both* boolean) :demo.h/both)(claim (:h/one* boolean) :demo.h/one)
"#;
/// The expansions of each form, and the relation that says the same.
const FORMS: [(&str, &str, &[&str]); 8] = [
    ("(app/over ?t)", "(?t :h/over* true)", &["(?t :todo/done true)", "(?t :todo/dropped true)"]),
    ("(app/val ?t ?v)", "(?t :h/val* ?v)", &["(?t :todo/rank ?v)", "(?t :todo/size ?v)"]),
    ("(app/tagged ?t)", "(?t :h/tagged* true)", &["(?t :todo/tag* _)", "(?t :todo/note* _)"]),
    ("(app/busy ?t)", "(?t :h/over* true)", &["(app/over ?t)", "(?t :todo/done true)"]),
    ("(app/three ?t)", "(?t :h/tagged* true)", &["(?t :todo/tag* _)", "(?t :todo/note* _)", "(?t :todo/tag* \"a\")"]),
    ("(app/same ?t)", "(?t :h/same* true)", &["(?t :todo/tag* ?x :todo/note* ?x)", "(?t :todo/rank ?x :todo/size ?x)"]),
    ("(app/both ?t)", "(?t :h/both* true)", &["(?t :todo/done true :todo/rank 1)", "(?t :todo/dropped true :todo/size 7)"]),
    ("(app/one ?t)", "(?t :h/one* true)", &["(?t :todo/done true :todo/rank 1)"]),
];
const FACTS: &str = r#"
(assert (t:1 :todo/title "one")) (assert (t:2 :todo/title "two")) (assert (t:3 :todo/title "three")) (assert (t:4 :todo/title "four"))
(assert (t:1 :todo/done true)) (assert (t:2 :todo/dropped true)) (assert (t:3 :todo/done true)) (assert (t:3 :todo/dropped true))
(assert (t:1 :todo/rank 1)) (assert (t:2 :todo/size 5)) (assert (t:3 :todo/rank 3)) (assert (t:3 :todo/size 7)) (assert (t:4 :todo/rank 2)) (assert (t:4 :todo/size 2))
(assert (t:1 :todo/tag* "a")) (assert (t:1 :todo/tag* "b")) (assert (t:2 :todo/note* "a")) (assert (t:3 :todo/tag* "c")) (assert (t:3 :todo/note* "c"))
(assert (t:1 :todo/hits 0)) (assert (t:2 :todo/hits 0)) (assert (t:3 :todo/hits 0)) (assert (t:4 :todo/hits 0))
(assert (t:1 :todo/list l:1)) (assert (t:2 :todo/list l:1)) (assert (t:3 :todo/list l:1)) (assert (t:4 :todo/list l:2))
(assert (app:main :app/name "app"))
"#;

/// `text` with each form read as the relation that says the same.
fn by_hand(text: &str) -> String {
    let mut out = String::new();
    let mut rest = text;
    while let Some(at) = rest.find("(app/") {
        out.push_str(&rest[..at]);
        let end = at + rest[at..].find(')').unwrap();
        let words: Vec<&str> = rest[at + 1..end].split(' ').collect();
        let (_, said, _) = FORMS.iter().find(|f| f.0.starts_with(&format!("({} ", words[0]))).unwrap();
        let mut said = said.replace("?t", words[1]);
        if let Some(v) = words.get(2) { said = said.replace("?v", v); }
        out.push_str(&said);
        rest = &rest[end + 1..];
    }
    out + rest
}

async fn run(texts: &[String]) -> Result<(Result<Vec<String>, String>, usize)> {
    let (op, profile) = test_session_with_peer().await;
    let repo = test_repo(&op, &profile).await;
    let branch = repo.branch("main").open().perform(&op).await?;
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let (mut rows, mut warned) = (vec![], 0);
    let stored = std::env::var("STORED").is_ok() && texts.len() == 4;
    for (at, text) in texts.iter().enumerate() {
        if stored && at == 1 {
            // A second session, that knows the claims alone and the rules its branch stores.
            analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
            let claims = syntax_rules::check(&analyzer, CLAIMS, &op).await?;
            analyzer.applied(&claims);
        }
        let checked = if stored { syntax_rules::check_on(&analyzer, &branch, text, &op).await? } else { syntax_rules::check(&analyzer, text, &op).await? };
        if let Some(r) = checked.refusals().next() { return Ok((Err(format!("REFUSED {}", r.message.replace('\n', " "))), warned)); }
        warned += checked.diagnostics().iter().filter(|d| d.severity() == Severity::Warning).count();
        match apply(&mut analyzer, &branch, &checked, &op).await {
            Err(e) => return Ok((Err(format!("APPLY {e:#}")), warned)),
            Ok(applied) => for form in applied.answers.forms { match form.answered { Ok(a) => { let mut a: Vec<_> = a.iter().map(ToString::to_string).collect(); a.sort(); rows.extend(a) } Err(e) => return Ok((Err(format!("ANSWER {e:#}")), warned)) } },
        }
    }
    Ok((Ok(rows), warned))
}

#[tokio::test]
async fn either() -> Result<()> {
    let found = "(select (?t :todo/found* ?v))";
    let state = "(select (?t :todo/state ?v))";
    let hits = "(:todo/poke! {:item t:1}) (:todo/poke! {:item t:2}) (:todo/poke! {:item t:3}) (:todo/poke! {:item t:4}) (select (?t :todo/hits ?v)) (select (?t :todo/poked* ?p))";
    let total = "(select (_ :todo/total {:n ?n}))";
    let best = "(select (?t :todo/best {:n ?n}))";
    let list = "(select (app:main :app/list {:html ?h}))";
    let mut cases: Vec<(String, &str)> = vec![];
    for p in ["(app/over ?t)", "(app/busy ?t)", "(app/tagged ?t)", "(app/three ?t)", "(app/same ?t)", "(?t :todo/tag* ?x) (app/same ?t)", "(?t :todo/rank ?x) (app/same ?t)", "(app/same ?t) (app/same ?t)", "(app/same ?t) (?t :todo/list ?l) (?o :todo/list ?l) (app/same ?o)", "(unless (app/same ?t))", "(?t :todo/tag* ?x) (unless (app/same ?t))", "(app/val ?t ?v)", "(app/val ?t 2)", "(app/val ?t _)", "(app/over ?t) (app/over ?t)", "(app/over ?t) (app/tagged ?t)", "(app/busy ?t) (app/tagged ?t)", "(app/over ?t) (unless (app/tagged ?t))", "(app/over ?t) (unless (app/over ?t))", "(unless (app/over ?t)) (unless (app/tagged ?t))", "(unless (app/over ?t) (app/tagged ?t))", "(unless (app/busy ?t))", "(unless (app/busy ?t) (?t :todo/title \"one\"))", "(unless (app/val ?t 2))", "(unless (app/val ?t _))", "(app/val ?t ?a) (app/val ?t ?b) (?a < ?b)", "(app/val ?t ?a) (unless (app/val ?t 7))", "(?t :todo/list ?l) (?o :todo/list ?l) (app/over ?o)", "(?t :todo/list ?l) (?o :todo/list ?l) (app/over ?t) (app/over ?o)", "(?t :todo/tag* ?x) (app/tagged ?t)", "(?t :todo/note* ?x) (app/tagged ?t)", "(?t :todo/tag* (count ?n)) (app/over ?t)", "(?t :todo/tag* (count ?n)) (app/tagged ?t)"] {
        let v = if p.contains("?a") { "?a" } else if p.contains("?v") { "?v" } else if p.contains("?x)") { "?x" } else if p.contains("?n") { "?n" } else { "true" };
        for title in ["(?t :todo/title _) ", ""] {
            cases.push((format!("(deduce (?t :todo/found* {v}) {title}{p})"), found));
            cases.push((format!("(deduce {{:when #{{{title}{p}}} :assert #{{(?t :todo/found* {v})}}}})"), found));
        }
        cases.push((format!("(concept (?t :todo/ended {{:title ?title}}) (?t :todo/title ?title) {p})(select (?t :todo/ended {{:title ?title}}))"), "(select (?t :todo/ended {:title ?title}))"));
        cases.push((format!("(deduce (?t :todo/state ?title) (?t :todo/title ?title) {p})"), state));
        for fold in ["count ?t", "count-distinct ?t", "count ?title"] { cases.push((format!("(concept (_ :todo/total {{:n ({fold})}}) (?t :todo/title ?title) {p})"), total)); }
        cases.push((format!("(effect (_ :todo/poke! {{:item ?t}}) @name :demo.todo/hit (?t :todo/hits ?h) {p} ({{:of ?h :with 1}} math/sum ?m) (assert (?t :todo/hits ?m)))"), hits));
        cases.push((format!("(effect (_ :todo/poke! {{:item ?t}}) @name :demo.todo/hit (?t :todo/title _) {p} (assert (?t :todo/poked* \"p\")))"), hits));
        cases.push((format!("(effect (_ :todo/poke! {{:item ?t}}) @name :demo.todo/hit (?t :todo/title ?title) {p} (retract (?t :todo/hits 0)) (assert (?t :todo/poked* ?title)))"), hits));
        cases.push((format!("(effect (_ :todo/poke! {{:item ?t}}) @name :demo.todo/hit (?t :todo/title _) {p} (send (:todo/again! {{:item ?t}})))(effect (_ :todo/again! {{:item ?t}}) (?t :todo/hits ?h) ({{:of ?h :with 1}} math/sum ?m) (assert (?t :todo/hits ?m)))"), hits));
        cases.push((format!("(view/html (app:main :app/list ?html) (app:main :app/name _) (?t :todo/title ?title) {p} (?html = [:ul ... #{{[:li ?title]}}]))"), list));
        cases.push((format!("(view/html (app:main :app/list ?html) (app:main :app/name ?name) (?t :todo/title \"one\") {p} (?html = [:p ?name]))"), list));
    }
    for head in ["(max ?v)", "(min ?v)", "(last ?v)", "(sum ?v)", "(avg ?v)", "(list ?v by: ?v)", "(distinct ?v)", "(:one ?v)", "(:max ?v)", "?v"] {
        cases.push((format!("(concept (?t :todo/best {{:n {head}}}) (?t :todo/title _) (app/val ?t ?v))"), best));
        cases.push((format!("(concept (?l :todo/best {{:n {head}}}) (?t :todo/list ?l) (app/val ?t ?v))"), best));
        cases.push((format!("(concept (?l :todo/best {{:n {head}}}) (?t :todo/list ?l) (?t :todo/rank ?v) (app/over ?t))"), best));
        cases.push((format!("(deduce (?t :todo/found* {head}) (app/val ?t ?v))"), found));
        cases.push((format!("(deduce (?l :todo/found* {head}) (?t :todo/list ?l) (?t :todo/rank ?v) (app/over ?t))"), found));
    }
    for extra in ["(deduce (?t :todo/state \"over\") (app/over ?t))(deduce (?t :todo/state \"tagged\") (app/tagged ?t))", "(deduce (?t :todo/state \"over\") :name :my/over (app/over ?t))"] { cases.push((extra.to_string(), state)); }
    cases.push(("(deduce (?t :todo/done true) (app/over ?t))".into(), "(select (?t :todo/done ?v))"));
    cases.push(("(deduce (?t :todo/found* true) (?t :todo/title _) (unless (app/over ?t)))(deduce (?t :todo/dropped true) (?t :todo/found* true))".into(), found));
    cases.push(("(effect (app/over ?t) (assert (?t :todo/poked* \"p\")))".into(), hits));
    cases.push(("(effect (_ :todo/poke! {:item ?t}) (app/over ?t) (assert (?t :todo/poked* \"p\")) (retract (?t :todo/done true)))".into(), hits));
    if let Ok(file) = std::env::var("CASES") {
        cases = std::fs::read_to_string(file)?.lines().filter(|l| l.contains('|')).map(|l| { let (r, a) = l.split_once('|').unwrap(); (r.to_string(), &*Box::leak(a.to_string().into_boxed_str())) }).collect();
    }
    let show = std::env::var("SHOW").is_ok();
    let mut hand = String::new(); let mut macros = String::new();
    for (form, said, made) in FORMS {
        if std::env::var("STORED").is_ok() && (form.contains("same") || form.contains("both") || form.contains("one")) { continue }
        if form.contains("busy") { for m in made { macros.push_str(&format!("(deduce (?f :syntax/expansion* `{m}) (?f :syntax/form `{form}))")); } continue }
        for m in made { macros.push_str(&format!("(deduce (?f :syntax/expansion* `{m}) (?f :syntax/form `{form}))")); if !form.contains("three") { hand.push_str(&format!("(deduce {said} {})", m)); } }
    }
    let mut n = [0usize; 4];
    for (rule, ask) in cases {
        let (m, warned) = run(&if std::env::var("SELECT").is_ok() { vec![format!("{CLAIMS}{rule}"), FACTS.into(), format!("{macros}{ask}")] } else if std::env::var("STORED").is_ok() { vec![format!("{CLAIMS}{macros}"), rule.clone(), FACTS.into(), ask.into()] } else { vec![format!("{CLAIMS}{macros}{rule}"), FACTS.into(), ask.into()] }).await?;
        let (h, _) = run(&[format!("{CLAIMS}{hand}{}", by_hand(&rule)), FACTS.into(), by_hand(ask)]).await?;
        n[0] += 1;
        match (&m, &h) {
            (Ok(a), Ok(b)) if a == b => { n[1] += 1; if show { println!("%%SAME ({warned}) {rule}\n     {a:?}"); } if warned == 0 { println!("%%NOT WARNED {rule} {ask}"); } }
            (Err(_), Err(_)) => { n[2] += 1; println!("%%BOTH REFUSE {rule} {ask}\n     M {}\n     H {}", m.unwrap_err().chars().take(260).collect::<String>(), h.unwrap_err().chars().take(200).collect::<String>()); }
            _ => { n[3] += 1; println!("%%DIFFER {rule} {ask}\n     M {}\n     H {}", format!("{m:?}").chars().take(420).collect::<String>(), format!("{h:?}").chars().take(420).collect::<String>()); }
        }
    }
    println!("%%all {} same {} both refuse {} differ {}", n[0], n[1], n[2], n[3]);
    Ok(())
}

const CHANGES: [&str; 6] = [
    "(assert (t:4 :todo/dropped true)) (retract (t:3 :todo/done true))",
    "(retract (t:1 :todo/tag* \"a\")) (assert (t:2 :todo/tag* \"a\")) (assert (t:4 :todo/note* \"z\"))",
    "(retract (t:3 :todo/dropped true)) (assert (t:2 :todo/done true))",
    "(assert (t:1 :todo/size 1)) (assert (t:4 :todo/rank 9)) (retract (t:3 :todo/size 7))",
    "(assert (t:5 :todo/title \"five\")) (assert (t:5 :todo/done true)) (assert (t:5 :todo/rank 2)) (assert (t:5 :todo/list l:1))",
    "(retract (t:2 :todo/done true)) (retract (t:2 :todo/dropped true)) (assert (t:1 :todo/title \"uno\"))",
];
/// Each select of CASES kept live over CHANGES, against itself asked anew.
#[tokio::test]
async fn live() -> Result<()> {
    use dialog_notation::live::Live;
    use dialog_notation::Step;
    let mut macros = String::new();
    let mut hand = String::new();
    for (form, said, made) in FORMS {
        for m in made { macros.push_str(&format!("(deduce (?f :syntax/expansion* `{m}) (?f :syntax/form `{form}))")); if !form.contains("three") && !form.contains("busy") { hand.push_str(&format!("(deduce {said} {m})")); } }
    }
    let Ok(file) = std::env::var("CASES") else { return Ok(()) };
    let sort = |rows: Vec<String>| { let mut r = rows; r.sort(); r };
    let (mut n, mut bad, mut steps) = (0, 0, 0);
    for line in std::fs::read_to_string(file)?.lines() {
        let ask = line.trim_start_matches('|');
        let (op, profile) = test_session_with_peer().await;
        let repo = test_repo(&op, &profile).await;
        let branch = repo.branch("main").open().perform(&op).await?;
        let mut analyzer = Analyzer::new()?;
        for text in [format!("{CLAIMS}{hand}"), FACTS.to_string()] { let c = syntax_rules::check(&analyzer, &text, &op).await?; apply(&mut analyzer, &branch, &c, &op).await?; }
        let checked = syntax_rules::check(&analyzer, &format!("{macros}{ask}"), &op).await?;
        let Some(Step::Query(q)) = checked.steps().iter().find(|s| matches!(s, Step::Query(_))) else { continue };
        let live = Live::new(branch.clone());
        let mut standing = live.standing((**q).clone())?;
        n += 1;
        let mut held: Vec<String> = vec![];
        for change in [""].into_iter().chain(CHANGES) {
            if !change.is_empty() { let c = syntax_rules::check(&analyzer, change, &op).await?; apply(&mut analyzer, &branch, &c, &op).await?; }
            for _ in 0..2 { match standing.poll(&op).await { Ok(Some(rows)) => held = rows.iter().map(ToString::to_string).collect(), Ok(None) => {}, Err(e) => { println!("%%POLL {ask} {e}"); } } }
            let now = apply(&mut analyzer, &branch, &checked, &op).await?;
            let mut again = vec![]; for f in now.answers.forms { again.extend(f.answered?.iter().map(ToString::to_string)); }
            let by = syntax_rules::check(&analyzer, &by_hand(ask), &op).await?;
            let mut said = None; if by.refusals().next().is_none() { let mut v = vec![]; for f in apply(&mut analyzer, &branch, &by, &op).await?.answers.forms { v.extend(f.answered?.iter().map(ToString::to_string)); } said = Some(sort(v)); }
            steps += 1;
            let (h, a) = (sort(held.clone()), sort(again));
            if h != a || said.as_ref().is_some_and(|s| *s != a) { bad += 1; if bad < 12 { println!("%%LIVE {ask} after {change}\n   live {h:?}\n   anew {a:?}\n   hand {said:?}"); } }
        }
    }
    println!("%%live selects {n} steps {steps} differ {bad}");
    Ok(())
}
