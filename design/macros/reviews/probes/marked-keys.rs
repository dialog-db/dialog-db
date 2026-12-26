//! What a macro makes of a key a form may leave out, for many templates: by
//! both evaluators, and by a rule the branch stores.
use dialog_notation::syntax_rules::{Eval, Rules, StoredRules, check};
use dialog_notation::{Analyzer, Syntax, apply, read};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
fn trees(t: &str) -> anyhow::Result<Vec<Syntax>> { Ok(read(t)?.iter().map(Syntax::try_from).collect::<Result<_, _>>()?) }
#[tokio::test]
async fn templates() -> anyhow::Result<()> {
    let claims = "(claim (:app/name text) :demo.app/name)(claim (:app/nick (option text)) :demo.app/nick)(claim (:app/req text) :demo.app/req)(claim (:app/card {:name text :nick (option text)}) :demo.app/card)(claim (:app/go {:n text}) :demo.app/go)(claim (:app/x (option text)) :demo.app/x)(claim (:app/both text) :demo.app/both)(claim (:app/rec {:name text :nick text}) :demo.app/rec)(claim (:app/any any) :demo.app/any)(claim (:app/nicks* (option text)) :demo.app/nicks)(claim (:app/lone {:nick (option text)}) :demo.app/lone)";
    let forms = ["(app/p {:who person:ada :name \"Ada\" :nick \"A\"})", "(app/p {:who person:ada :name \"Ada\"})"];
    let pat = "{:who ?p :name ?name :nick (option ?nick)}";
    let mut cases: Vec<(&str, &str, String)> = vec![];
    for t in [
        // rules a macro writes, whose own option is about its own variable
        "(deduce {:when #{(?t :app/name ?m) (?t :app/nick (option ?n))} :assert #{(?t :app/any [?m ?n])}})",
        "(deduce {:when #{(?p :app/name ?name) (?p :app/nick (option ?n)) ({:source ?n :fallback \"none\"} coalesce ?v)} :assert #{(?p :app/any ?v)}})",
        "(deduce (?t :app/any ?v) (?t :app/nick (option ?n)) ({:source ?n :fallback ?name} coalesce ?v))",
        "(induce {:when #{(?t :app/name ?m) (?t :app/nick (option ?n))} :assert #{(?t :app/req ?m) (?p :app/nick (option ?nick))}})",
        "(induce {:when #{(?t :app/name ?m) (?t :app/nick (option ?n))} :assert #{(?t :app/req ?m) (?p :app/nick (option ?n))}})",
        "(induce {:when #{(?t :app/nick (option ?nick))} :assert #{(?t :app/req ?name)}})",
        "(select (?p :app/name ?m :app/nick (option ?n)))",
        "(select (?p :app/name ?m :app/nick (option ?nick)))",
        "(select (?p :app/name ?name :app/nick (option ?name)))",
        "(deduce (?p :app/nick (option ?nick)) (?p :app/name _))",
        "(concept (?p :app/any {:n ?n}) (?p :app/nick (option ?n)))",
        "(concept {:app/x (option ?n)} (?p :app/nick (option ?n)))",
        "(effect (assert (?p :app/name ?name :app/nick (option ?nick))) (?p :app/req _))",
        "(claim (:app/z (option text)) :demo.app/z)",
        "(claim (:app/z {:a (option text) :b ?name}) :demo.app/z)",
        // the mark
        "(assert (?p :app/name ?name :app/nick (option ?nick)))",
        "(assert (?p :app/nick (option ?nick) :app/name ?name :in :session))",
        "(assert (?p :app/name (option ?name)))",
        "(assert (?p :app/name ?name :app/req (option ?nick)))",
        "(assert (?p :app/name ?name :app/unknown (option ?nick)))",
        "(assert (?p :app/name ?name :app/any (option ?nick)))",
        "(assert (?p :app/name ?name :app/nicks* (option ?nick)))",
        "(assert (?p :app/card {:name ?name :nick (option ?nick)}))",
        "(assert (?p :app/lone {:nick (option ?nick)}))",
        "(assert (?p :app/rec {:name ?name :nick (option ?nick)}))",
        "(assert (?p :app/card {:name ?name :nick (option ?name)}))",
        "(assert (?p :app/nick (option ?name)))",
        "(effect (?q :app/go! {:n _}) @name :app/eff (assert (?q :app/name ?name :app/nick (option ?nick))))",
        "(effect (?q :app/go! {:n _}) @name :app/eff (?q :app/nick (option ?n)) (assert (?q :app/name ?name :app/x (option ?n))))",
        "(induce {:when #{(?t :app/name ?m) (?t :app/nick (option ?n))} :assert #{(?t :app/both ?m) (?t :app/x (option ?n))}})",
        "(deduce (?p :app/both ?name) (?p :app/x _) (unless (?p :app/nick (option ?n))) (?p :app/any ?n))",
        "(assert (?p :app/any {:list [{:nick (option ?nick)}]}))",
        "(assert (?p :app/name ?name :app/any [\"x\" (option ?nick)]))",
        "(assert (?p :app/name ?name :app/any '(option ?nick)))",
        "(assert {:who ?p :nick (option ?nick)})",
        "(assert {:app/name ?name :app/nick (option ?nick)})",
        "(assert (?p {:app/name ?name :app/nick (option ?nick)}))",
        "#{(assert (?p :app/name ?name)) (assert (?p :app/nick (option ?nick)))}",
        "(app/other {:who ?p :nick (option ?nick)})",
        "(assert (?p :app/name ?name :app/nick (option (text ?nick))))",
        "(assert (?p :app/name ?name :app/nick (option \"x\")))",
        "(assert (?p :app/name ?name (option ?nick) 1))",
    ] { cases.push(("nick", t, format!("(deduce (?f :syntax/expansion* `{t}) (?f :syntax/form `(app/p {pat})))"))); }
    for (what, p, t) in [
        ("rec", "{:who ?p :name ?name :nick (option {:a ?a :b ?b})}", "(assert (?p :app/name ?name :app/nick (option ?a) :app/any (option ?b)))"),
        ("inner option", "{:who ?p :name ?name :nick (option {:a (option ?a) :b ?b})}", "(assert (?p :app/name ?name :app/nick (option ?a) :app/any (option ?b)))"),
        ("run", "{:who ?p :name ?name :nick (option [... ?n])}", "(assert (?p :app/name ?name :app/any (option [... ?n])))"),
        ("run bare", "{:who ?p :name ?name :nick (option [... ?n])}", "(assert (?p :app/name ?name :app/any [... ?n]))"),
        ("typed", "{:who ?p :name ?name :nick (option ?nick)}", "(assert (?p :app/name ?name :app/nick (option ?nick) :app/any ?nick))"),
        ("same twice", "{:who ?p :name ?name :nick (option ?nick) :alias (option ?nick)}", "(assert (?p :app/name ?name :app/nick (option ?nick)))"),
        ("rest", "{:who ?p :nick (option ?nick) ... ?r}", "(assert (?p :app/name \"n\" :app/nick (option ?nick) :app/any ?r))"),
    ] { cases.push((what, t, format!("(deduce (?f :syntax/expansion* `{t}) (?f :syntax/form `(app/p {p})))"))); }
    for (what, t, rule) in &cases {
        println!("%% {what} {t}");
        let (op, profile) = test_session_with_peer().await;
        let mut two = vec![];
        for eval in [Eval::Inverted, Eval::Engine] {
            two.push(match Rules::read_by(rule, eval) { Err(e) => format!("REFUSED {}", e.to_string().chars().take(330).collect::<String>()), Ok(r) => {
                let mut row = vec![];
                for f in forms { for given in [f.to_string(), f.replace("\"A\"", "{:a \"x\" :b \"y\"}"), f.replace("\"A\"", "[\"u\" \"v\"]")] { if given == f && row.len() > 0 && f == forms[1] && row.len() > 3 { continue }
                    row.push(match r.expand(&trees(&given)?, &op).await { Err(e) => format!("ROUND {e}"), Ok(mut m) => match m.remove(0) { Err(e) => format!("ERR {}", e.to_string().chars().take(90).collect::<String>()), Ok(e) => e.forms.iter().map(ToString::to_string).collect::<Vec<_>>().join(" & ") } }); } }
                row.dedup(); row.join("\n      ") } });
        }
        println!("   I {}", two[0]);
        if two[0] != two[1] { println!("   E {}", two[1]); }
        let repo = test_repo(&op, &profile).await;
        let branch = repo.branch("main").open().perform(&op).await?;
        let mut a = Analyzer::new()?;
        for (n, text) in [claims, rule, forms[0], forms[1]].into_iter().enumerate() {
            let show = |c: &dialog_notation::Checked| c.diagnostics().iter().map(|d| format!("{}{}", if d.refusal.is_some() { "REFUSED " } else { "warned " }, d.message.chars().take(260).collect::<String>())).collect::<Vec<_>>().join(" ; ");
            match check(&a, &branch, text, &op).await {
                Err(e) => println!("   {n} ERR {e}"),
                Ok(c) => { if n > 0 { println!("   {n} {} {}", c.analyzed().iter().map(ToString::to_string).collect::<Vec<_>>().join(" & "), show(&c)); }
                    if c.refusals().next().is_none() { if let Err(e) = apply(&mut a, &branch, &c, &op).await { println!("   {n} APPLY {e}") } } else if n == 0 { panic!("claims {}", show(&c)) } }
            }
        }
        // The rule and the uses in one text must say the same.
        let one = check(&Analyzer::new()?, StoredRules::None, &format!("{claims}{rule}{}{}", forms[0], forms[1]), &op).await;
        println!("   one text: {}", match one { Err(e) => format!("ERR {e}"), Ok(c) => format!("refusals {}", c.refusals().count()) });
    }
    Ok(())
}
