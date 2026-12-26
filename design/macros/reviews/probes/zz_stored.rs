//! Each case of a list, by its rules as written and by the same rules stored
//! and read back, each printed where the two differ. `IN`: a JSON list of
//! `{rules, forms}`; `OUT`, `PART`, `OF`.
use dialog_notation::syntax_rules::{Rules, stored, told};
use dialog_notation::{Syntax, read};
use dialog_peer::helpers::test_session_with_peer;
use futures_util::FutureExt;
fn trees(text: &str) -> anyhow::Result<Vec<Syntax>> { Ok(read(text)?.iter().map(Syntax::try_from).collect::<Result<_, _>>()?) }
async fn given(rules: Result<Rules, String>, forms: &[String]) -> anyhow::Result<Vec<String>> {
    let rules = match rules { Ok(r) => r, Err(e) => return Ok(vec![format!("RULES {e}")]) };
    let (op, _p) = test_session_with_peer().await;
    let mut out = vec![];
    for form in forms {
        out.push(match rules.expand(&trees(form)?, &op).await {
            Err(e) => format!("ENGINE {e}"),
            Ok(mut m) => match m.remove(0) { Err(_) => "-".into(), Ok(e) => { let mut k: Vec<String> = e.forms.iter().map(|f| f.entity().map(|e| e.to_string()).unwrap_or_default()).collect(); k.sort(); let mut v: Vec<String> = e.forms.iter().map(ToString::to_string).collect(); v.sort(); format!("{} #{} w{}", v.join(" & "), k.concat(), e.warnings.len()) } } });
    }
    Ok(out)
}
#[tokio::test]
async fn round() -> anyhow::Result<()> {
    use std::io::Write;
    let cases: Vec<serde_json::Value> = serde_json::from_str(&std::fs::read_to_string(std::env::var("IN")?)?)?;
    let part: usize = std::env::var("PART")?.parse()?; let of: usize = std::env::var("OF")?.parse()?;
    let mut out = std::io::BufWriter::new(std::fs::File::create(std::env::var("OUT")?)?);
    for (n, c) in cases.iter().enumerate().filter(|(n, _)| n % of == part) {
        let rules = c["rules"].as_str().unwrap(); let forms: Vec<String> = c["forms"].as_array().unwrap().iter().map(|f| f.as_str().unwrap().into()).collect();
        let one = async {
            let all = trees(rules)?;
            let (claims, deduces): (Vec<_>, Vec<_>) = all.iter().cloned().partition(|t| t.applies() == Some("claim"));
            let here = given(Rules::of(&all).map_err(|e| e.to_string()), &forms).await?;
            let mut back = String::new(); let mut ids: Vec<String> = vec![];
            let kept = deduces.iter().map(|d| stored(d, &claims)).collect::<Result<Vec<_>, _>>();
            let there = match kept { Err(e) => vec![format!("STORE {e}")], Ok(kept) => { ids = kept.iter().map(|k| k.entity().to_string()).collect(); match told(&kept) { Err(e) => vec![format!("TOLD {e}")], Ok(f) => { back = f.iter().map(ToString::to_string).collect::<Vec<_>>().join(" "); given(Rules::of(&f).map_err(|e| e.to_string()), &forms).await? } } } };
            anyhow::Ok((here, there, format!("{back} ;; {}", ids.join(" "))))
        };
        let (here, there, back) = match std::panic::AssertUnwindSafe(one).catch_unwind().await { Err(_) => (vec!["PANIC".into()], vec!["PANIC".into()], String::new()), Ok(Err(e)) => (vec![format!("ERR {e}")], vec![format!("ERR {e}")], String::new()), Ok(Ok(v)) => v };
        writeln!(out, "{}", serde_json::json!({"n": n, "rules": rules, "forms": forms, "here": here, "there": there, "back": back}))?;
        out.flush()?;
    }
    Ok(())
}
