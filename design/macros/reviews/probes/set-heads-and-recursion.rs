#![allow(deprecated)]
use anyhow::Result;
use dialog_notation::{Analyzer, apply, check};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
async fn data(label: &str, card: &str, rule: &str) -> Result<()> {
    let base = format!(
        r#"(claim (:m/x{card} any) :app.m/x) (claim (:m/y any) :app.m/y)
(assert (o:1 :m/x{card} #{{1}})) (assert (o:1 :m/y #{{2}}))
(assert (o:2 :m/x{card} [#{{1}}])) (assert (o:2 :m/y #{{2}}))
(assert (o:3 :m/x{card} [1 [2 3]]))"#
    );
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let mut analyzer = Analyzer::new()?;
    for text in [base.as_str(), rule, &format!("(select (?o :m/x{card} ?v))")] {
        let checked = check(&mut analyzer, text);
        if let Some(refused) = checked.refusals().next() {
            println!("@@ {label}{card}: REFUSED {}", refused.message);
            return Ok(());
        }
        let applied = apply(&mut analyzer, &branch, &checked, &operator).await?;
        for form in applied.answers.forms {
            match form.answered {
                Ok(rows) => println!("@@ {label}{card}: {} rows {:?}", rows.len(), rows.iter().take(6).map(|r| r.to_string().chars().take(90).collect::<String>()).collect::<Vec<_>>()),
                Err(e) => println!("@@ {label}{card}: ERR {e}"),
            }
        }
    }
    Ok(())
}
async fn case(label: &str, read: &str, more: &str, write: &str) {
    for card in ["", "*"] {
        let rule = format!("(deduce {{:when #{{(?o :m/x{card} {read}) {more}}} :assert #{{(?o :m/x{card} {write})}}}})");
        match tokio::time::timeout(std::time::Duration::from_secs(6), data(label, card, &rule)).await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => println!("@@ {label}{card}: FAILED {}", e.to_string().chars().take(300).collect::<String>()),
            Err(_) => println!("@@ {label}{card}: NO END in 6 s"),
        }
    }
}
macro_rules! t { ($n:ident, $($a:expr),*) => { #[tokio::test] async fn $n() { case(stringify!($n), $($a),*).await } } }

/// Whether a rule of one pass, no recursion, can be installed and read.
async fn plain(label: &str, rule: &str) {
    let text = r#"(claim (:m/x any) :app.m/x) (claim (:m/y any) :app.m/y) (claim (:m/z any) :app.m/z)
(assert (o:1 :m/x [#{1}])) (assert (o:1 :m/y #{2}))"#;
    let go = async {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let mut analyzer = Analyzer::new()?;
        for text in [text, rule, "(select (?o :m/z ?v))"] {
            let checked = check(&mut analyzer, text);
            if let Some(refused) = checked.refusals().next() {
                println!("@@ {label}: REFUSED {}", refused.message);
                return Ok(());
            }
            let applied = apply(&mut analyzer, &branch, &checked, &operator).await?;
            for form in applied.answers.forms {
                if let Ok(rows) = form.answered { println!("@@ {label}: {:?}", rows.iter().map(|r| r.to_string()).collect::<Vec<_>>()); }
            }
        }
        anyhow::Ok(())
    };
    if let Err(e) = go.await { println!("@@ {label}: FAILED {e}"); }
}
#[tokio::test]
async fn plains() {
    let r = |x: &str, y: &str, head: &str| format!("(deduce {{:when #{{(?o :m/x [{x}]) (?o :m/y {y})}} :assert #{{(?o :m/z {head})}}}})");
    for (x, y) in [("?a", "?b"), ("?b", "?a"), ("?p", "?q"), ("?q", "?p")] {
        for head in ["#{... X ... Y}", "[#{... X ... Y}]", "#{X Y}", "#{[X] [Y]}", "#{... X Y}"] {
            let mut names = [x, y];
            for flip in [false, true] {
                if flip { names.reverse(); }
                let head = head.replace('X', names[0]).replace('Y', names[1]);
                plain(&format!("x={x} y={y} {head}"), &r(x, y, &head)).await;
            }
        }
    }
}

/// What is set aside, for a rule over a relation of one value.
async fn aside(label: &str, read: &str, more: &str, write: &str) {
    let base = r#"(claim (:m/x any) :app.m/x) (claim (:m/y any) :app.m/y)
(claim (:rule/quarantined entity) :dialog.rule/quarantined)
(assert (o:1 :m/x #{1})) (assert (o:1 :m/y #{2})) (assert (o:2 :m/x [#{1}])) (assert (o:2 :m/y #{2}))"#;
    let rule = format!("(deduce {{:when #{{(?o :m/x {read}) {more}}} :assert #{{(?o :m/x {write})}}}})");
    let go = async {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let mut analyzer = Analyzer::new()?;
        for text in [base, &rule, "(select (?r :rule/quarantined ?c))", "(select (?o :m/x ?v))"] {
            let checked = check(&mut analyzer, text);
            if let Some(refused) = checked.refusals().next() {
                println!("%% {label}: REFUSED {}", refused.message);
                return Ok(());
            }
            let applied = apply(&mut analyzer, &branch, &checked, &operator).await?;
            for form in applied.answers.forms {
                match form.answered { Ok(rows) => println!("%% {label}: {:?}", rows.iter().map(|r| r.to_string().chars().take(100).collect::<String>()).collect::<Vec<_>>()), Err(e) => println!("%% {label}: ERR {e}") }
            }
        }
        anyhow::Ok(())
    };
    match tokio::time::timeout(std::time::Duration::from_secs(6), go).await {
        Ok(Ok(())) => {}
        Ok(Err(e)) => println!("%% {label}: FAILED {e}"),
        Err(_) => println!("%% {label}: NO END"),
    }
}
#[tokio::test]
async fn asides() {
    aside("same", "?r", "", "?r").await;
    aside("one spread", "?r", "", "#{#{... ?r}}").await;
    aside("wrap", "?r", "", "[?r]").await;
    aside("two, read first", "?a", "(?o :m/y ?b)", "#{#{... ?a ... ?b}}").await;
    aside("two, read last", "?b", "(?o :m/y ?a)", "#{#{... ?a ... ?b}}").await;
    aside("flat two, read first", "?a", "(?o :m/y ?b)", "#{... ?a ... ?b}").await;
    aside("flat two, read last", "?b", "(?o :m/y ?a)", "#{... ?a ... ?b}").await;
    aside("list two, read first", "?a", "(?o :m/y ?b)", "[#{... ?a ... ?b}]").await;
    aside("list two, read last", "?b", "(?o :m/y ?a)", "[#{... ?a ... ?b}]").await;
}
