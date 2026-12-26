//! What a check says of each document of a list: refusals, warnings, steps with
//! their identities, and what the session answers after it is applied.
use dialog_notation::syntax_rules::{StoredRules, check};
use dialog_notation::{Analyzer, Step, apply, compiler};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
#[tokio::test]
async fn dump() -> anyhow::Result<()> {
    let docs: Vec<serde_json::Value> = serde_json::from_str(&std::fs::read_to_string("/tmp/ex/docs.json")?)?;
    let part: usize = std::env::var("PART")?.parse()?; let of: usize = std::env::var("OF")?.parse()?;
    let mut out = std::io::BufWriter::new(std::fs::File::create(std::env::var("OUT")?)?);
    use std::io::Write;
    for (n, doc) in docs.iter().enumerate().filter(|(n, _)| n % of == part) {
        let text = doc["text"].as_str().unwrap().to_string();
        let one = async {
            let (op, profile) = test_session_with_peer().await;
            let mut lines = vec![];
            let mut a = Analyzer::new()?;
            let say = |c: &dialog_notation::Checked, by: &str, lines: &mut Vec<String>| {
                for d in c.diagnostics() { lines.push(format!("{by} {} {:?} at {:?} form {:?}", if let Some(e) = &d.refusal { format!("REFUSED[{}]", format!("{e:?}").split(['(', '{', ' ']).next().unwrap_or("")) } else { "warned".into() }, d.message, d.path, d.form.as_ref().map(ToString::to_string))); }
                for s in c.steps() { lines.push(format!("{by} step {}", match s { Step::Deduce(r) => format!("deduce {}", r.this()), Step::Induce(r) => format!("induce {}", r.this()), other => format!("{other:?}").chars().take(400).collect() })); }
                for t in c.analyzed() { lines.push(format!("{by} analyzed {t}")); }
            };
            match check(&a, StoredRules::None, &text, &op).await {
                Err(e) => lines.push(format!("check ERR {e}")),
                Ok(c) => { say(&c, "check", &mut lines);
                    if c.refusals().next().is_none() {
                        let repo = test_repo(&op, &profile).await;
                        let branch = repo.branch("main").open().perform(&op).await?;
                        match apply(&mut a, &branch, &c, &op).await { Err(e) => lines.push(format!("apply ERR {e}")), Ok(r) => for f in r.answers.forms { lines.push(match f.answered { Ok(rows) => format!("rows {rows:?}"), Err(e) => format!("answer ERR {e}") }) } }
                    } }
            }
            say(&compiler::check(&Analyzer::new()?, &text), "alone", &mut lines);
            anyhow::Ok(lines)
        };
        use futures_util::FutureExt;
        let lines = match std::panic::AssertUnwindSafe(one).catch_unwind().await { Err(_) => vec!["PANIC".into()], Ok(Err(e)) => vec![format!("ERR {e}")], Ok(Ok(l)) => l };
        writeln!(out, "{}", serde_json::json!({"n": n, "lines": lines}))?;
        out.flush()?;
    }
    Ok(())
}
