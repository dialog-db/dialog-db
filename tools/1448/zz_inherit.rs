use anyhow::Result;
#[path = "support/session.rs"]
mod session;
use session::Notebook;
#[dialog_common::test]
async fn zz_inherit() -> Result<()> {
    let lo = "(claim (:p/lo integer) :app.p/lo) (claim (:p/up entity) :app.p/up) (claim (:rule/error text) :dialog.rule/error)";
    let chain = "(assert (p:1 :p/lo 3)) (assert (p:2 :p/up p:1)) (assert (p:3 :p/up p:2))";
    let own = "(assert (p:1 :p/lo 3)) (assert (p:2 :p/up p:1)) (assert (p:2 :p/lo 7)) (assert (p:3 :p/up p:2))";
    let cases: [(&str, &str, &str, &str); 8] = [
        ("record ?r", "{:at integer}", "(deduce (?p :k/a {:at ?t}) (?p :p/lo ?t))", "(deduce (?p :k/a ?r) (?p :p/up ?q) (?q :k/a ?r))"),
        ("record spelled", "{:at integer}", "(deduce (?p :k/a {:at ?t}) (?p :p/lo ?t))", "(deduce (?p :k/a {:at ?t}) (?p :p/up ?q) (?q :k/a {:at ?t}))"),
        ("scalar", "integer", "(deduce (?p :k/a ?t) (?p :p/lo ?t))", "(deduce (?p :k/a ?t) (?p :p/up ?q) (?q :k/a ?t))"),
        ("scalar, read first", "integer", "(deduce (?p :k/a ?t) (?p :p/lo ?t))", "(deduce (?p :k/a ?t) (?q :k/a ?t) (?p :p/up ?q))"),
        ("scalar any", "any", "(deduce (?p :k/a ?t) (?p :p/lo ?t))", "(deduce (?p :k/a ?t) (?p :p/up ?q) (?q :k/a ?t))"),
        ("many scalar", "[many integer]", "(deduce (?p :k/a ?t) (?p :p/lo ?t))", "(deduce (?p :k/a ?t) (?p :p/up ?q) (?q :k/a ?t))"),
        ("many record", "[many {:at integer}]", "(deduce (?p :k/a {:at ?t}) (?p :p/lo ?t))", "(deduce (?p :k/a ?r) (?p :p/up ?q) (?q :k/a ?r))"),
        ("entity", "entity", "(deduce (?p :k/a ?p) (?p :p/lo ?t))", "(deduce (?p :k/a ?r) (?p :p/up ?q) (?q :k/a ?r))"),
    ];
    for (name, ty, base, step) in cases { for (data, facts) in [("chain", chain), ("own beside", own)] { for order in [[base, step], [step, base]] {
        let mut n = Notebook::open().await?;
        n.submit(lo).await?;
        println!("== {name} | {data} | {}", if order[0] == base { "base first" } else { "step first" });
        for d in [facts.to_string(), format!("(claim (:k/a {ty}) :app.k/a)"), order[0].into(), order[1].into()] {
            if let Err(e) = n.submit(&d).await { println!("  REFUSED {d}: {e:#}"); }
        }
        for s in ["(select (?p :k/a ?v))", "(select (?r :rule/error ?v))"] {
            println!("  {s} -> {:?}", n.submit(s).await.map(|(r, _)| r).map_err(|e| format!("{e:#}").chars().take(300).collect::<String>()));
        }
    }}}
    Ok(())
}
