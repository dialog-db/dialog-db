//! Append to rust/dialog-notation/src/syntax_rules/reading.rs and run
//! `SEED=7 cargo test -p dialog-notation --lib zz_fuzz -- --nocapture`.
#[cfg(test)]
mod zz_fuzz {
    use anyhow::Result;
    use dialog_common::{Holds, held_key};
    use dialog_peer::helpers::{test_repo, test_session_with_peer};
    use dialog_repository::Branch;
    use std::sync::Arc;
    use super::super::check_on;
    use super::super::stored::{attributes, defined, stored};
    use super::super::lower;
    use super::*;
    use crate::live::Reader;
    use crate::{Analyzer, Syntax, apply, phase};

    const CLAIMS: &str = "(claim (:app/greeting* text) :demo.app/greeting)(claim (:app/name* text) :demo.app/name)(claim (:app.loop/a* any) :app.loop/a)(claim (:app.loop/b* any) :app.loop/b)";
    const G: &str = "(?f :syntax/form `(app/greet ?who ?what))";
    fn rule(when: &str, then: &str) -> String { format!("(deduce {{:when #{{{when}}} :assert #{{(?f {then})}}}})") }
    fn pool() -> Vec<String> {
        let r = rule;
        vec![
            r(G, ":syntax/expansion* `(assert (?who :app/greeting* ?what))"),
            r(G, ":syntax/expansion* `(assert (?who :app/name* ?what))"),
            r(G, ":syntax/expansion* `(assert (?who :app/name* \"x\"))"),
            r("(?f :syntax/form `(app/hail ?who))", ":syntax/expansion* `(app/greet ?who \"hail\")"),
            r("(?f :syntax/form `(app/hail ?who))", ":syntax/expansion* `(app/call ?who \"hail\")"),
            r("(?f :syntax/form `(app/call ?who ?what))", ":syntax/expansion* `(assert (?who :app/greeting* ?what))"),
            r(G, ":syntax/warning* \"greeted\""),
            r(G, ":syntax/error* \"no\""),
            r(&format!("{G} (?f :app.loop/a* ?x)"), ":app.loop/a* \"text\""),
            r(&format!("{G} (?f :app.loop/a* ?x)"), ":app.loop/a* true"),
            r(G, ":app.loop/a* ?who"),
            r(G, ":app.loop/a* ?what"),
            r("(?f :app.loop/a* ?x)", ":syntax/expansion* `(assert (?x :app/name* \"via\"))"),
            r(&format!("{G} (unless (?f :app.loop/b* ?who))"), ":app.loop/a* ?who"),
            r(&format!("{G} (unless (?f :app.loop/a* ?who))"), ":app.loop/b* ?who"),
            r(&format!("{G} (?f :syntax/expansion* ?x)"), ":syntax/warning* \"expanded\""),
            r("(?f :app.loop/b* ?x)", ":syntax/warning* \"b\""),
            r(&format!("{G} (?f :app.loop/a* ?x)"), ":app.loop/b* (count ?x)"),
            r("(?f :syntax/form `(app/greet ?x ?y)) (unless (?f :syntax/expansion* `(app/even ?x)))", ":syntax/warning* \"odd\""),
        ]
    }
    const DOCS: [&str; 6] = ["(app/greet person:1 \"hello\")", "(app/hail person:1)", "(app/call person:1 \"c\")", "(app/greet person:1 \"a\") (app/hail person:2) (app/greet person:1 \"a\")", "(app/hail person:3) (app/call person:1 \"c\")", "(assert (person:1 :app/name* \"n\"))"];

    async fn said<E: Reader>(branch: &Branch, text: &str, env: &E) -> String {
        match check_on(&Analyzer::new().unwrap(), branch, text, env).await {
            Ok(c) => { let mut o: Vec<String> = c.origin.rows().iter().map(|r| format!("{r:?}")).collect(); o.sort(); format!("{:#?}\n{:#?}\n{o:#?}", c.diagnostics(), c.steps()) }
            Err(e) => format!("ERR {e}"),
        }
    }
    async fn both<E: Reader>(branch: &Branch, doc: &str, env: &E) -> (String, String, usize) {
        let text = format!("{CLAIMS}\n{doc}");
        let n = Readings::of(env).kept().read;
        let held = said(branch, &text, env).await;
        let hit = usize::from(Readings::of(env).kept().read == n);
        let was = Readings::of(env);
        env.hold(held_key::<Readings>(HELD), Arc::new(Readings::default()));
        let fresh = said(branch, &text, env).await;
        env.hold(held_key::<Readings>(HELD), Arc::new(was));
        (held, fresh, hit)
    }
    #[tokio::test]
    async fn fuzz() -> Result<()> {
        let claims = crate::parse(CLAIMS)?;
        let mut rules = vec![];
        for text in pool() {
            let tree = crate::parse(&text)?.remove(0);
            let kept = attributes(&claims);
            let made = stored(&tree, &claims).or_else(|e| { println!("%% refused alone: {e}"); defined(&lower::read(&tree, &phase::Rules::prelude())?.core, &kept) });
            match made { Ok(r) => rules.push(r), Err(e) => println!("%% no rule {e} {text}") }
        }
        println!("%% {} rules", rules.len());
        let (mut checks, mut hits, mut wrong, mut kinds, mut lag) = (0, 0, 0, std::collections::BTreeSet::new(), 0);
        let start = std::time::Instant::now();
        let mut seed: u64 = std::env::var("SEED").ok().and_then(|s| s.parse().ok()).unwrap_or(1);
        while start.elapsed().as_secs() < 300 {
            let (one, two) = test_session_with_peer().await;
            let repo = test_repo(&one, &two).await;
            let a1 = repo.branch("main").open().perform(&one).await?;
            let b1 = repo.branch("other").open().perform(&one).await?;
            let a2 = repo.branch("main").open().perform(&two).await?;
            let mut next = |n: usize| { seed ^= seed << 13; seed ^= seed >> 7; seed ^= seed << 17; (seed % n as u64) as usize };
            for _ in 0..40 {
                if start.elapsed().as_secs() > 400 { break; }
                if checks % 120 == 0 { eprintln!("%% at {checks} {hits} {wrong} {lag} {:?}", start.elapsed()); }
                let at = next(3);
                let r = rules[next(rules.len())].clone();
                let s = rules[next(rules.len())].clone();
                let op = next(8);
                macro_rules! on { ($b:expr, $e:expr) => {{
                    #[allow(deprecated)]
                    let done: Result<()> = async { match op {
                        0..=3 => { $b.transaction().assert(r).commit().publish().perform($e).await?; }
                        4 | 5 => { $b.transaction().retract(r).commit().publish().perform($e).await?; }
                        _ => {
                            let word = if op == 6 { "assert" } else { "retract" };
                            let text = format!("({word} ({} :syntax/approved-with* {}))", r.entity(), s.entity());
                            let mut analyzer = Analyzer::new()?;
                            let c = check_on(&analyzer, &$b, &text, $e).await?;
                            apply(&mut analyzer, &$b, &c, $e).await?;
                        }
                    } Ok(()) }.await;
                    if let Err(e) = done { kinds.insert(format!("op {op}: {}", e.to_string().chars().take(70).collect::<String>())); }
                }}}
                match at { 0 => on!(a1, &one), 1 => on!(b1, &one), _ => on!(a2, &two) }
                let doc = DOCS[next(DOCS.len())];
                let mains = [both(&a1, doc, &one).await, both(&b1, doc, &one).await, both(&a2, doc, &two).await];
                let now = repo.branch("main").open().perform(&one).await?;
                let now = said(&now, &format!("{CLAIMS}\n{doc}"), &one).await;
                if mains[0].1 != now || mains[2].1 != now { lag += 1; }
                for (held, fresh, hit) in mains {
                    checks += 1; hits += hit;
                    kinds.insert(format!("{} {} {}", held.contains("takes no part"), held.contains("approved-with"), held.contains("Error")));
                    if held != fresh { wrong += 1; if wrong < 4 { println!("%% WRONG {doc}\n{held}\n-----\n{fresh}"); } }
                }
            }
        }
        println!("%% checks {checks} from held {hits} wrong {wrong} lagging handle {lag}\n{kinds:#?}");
        Ok(())
    }
}
