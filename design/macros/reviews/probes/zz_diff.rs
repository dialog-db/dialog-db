//! Every case of a list, evaluated both ways, each printed where the two
//! differ. `IN`: a JSON list of `{rules, forms}`; `OUT`, `PART`, `OF`.
use dialog_notation::syntax_rules::{Eval, Rules};
use dialog_notation::{Syntax, read};
use dialog_peer::helpers::test_session_with_peer;
use futures_util::FutureExt;
fn trees(text: &str) -> anyhow::Result<Vec<Syntax>> { Ok(read(text)?.iter().map(Syntax::try_from).collect::<Result<_, _>>()?) }
fn said(form: &Syntax) -> String { match form.entity() { Ok(e) => e.to_string(), Err(e) => format!("no value {e}") } }
async fn given(rules: &str, forms: &[String], eval: Eval) -> anyhow::Result<Vec<(String, String)>> {
    let read = match Rules::of_by(&trees(rules)?, eval) { Ok(r) => r, Err(e) => { let s = format!("RULES {e}"); return Ok(vec![(s.clone(), s)]) } };
    let (op, _p) = test_session_with_peer().await;
    let mut out = vec![];
    for form in forms {
        let t = trees(form)?;
        let s = match read.expand(&t, &op).await {
            Err(e) => { let s = format!("ENGINE {e}"); (s.clone(), s) }
            Ok(mut m) => match m.remove(0) { Err(e) => { let s = format!("refused: {e}"); (s.clone(), s) }
                Ok(e) => { let mut k: Vec<String> = e.forms.iter().map(said).collect(); k.sort(); let mut v: Vec<String> = e.forms.iter().map(ToString::to_string).collect(); v.sort(); (format!("{k:?} {:?}", e.warnings), format!("{} {:?}", v.join(" & "), e.warnings)) } } };
        out.push(s);
    }
    Ok(out)
}
#[tokio::test]
async fn diff() -> anyhow::Result<()> {
    use std::io::Write;
    let cases: Vec<serde_json::Value> = serde_json::from_str(&std::fs::read_to_string(std::env::var("IN")?)?)?;
    let part: usize = std::env::var("PART")?.parse()?; let of: usize = std::env::var("OF")?.parse()?;
    let mut out = std::io::BufWriter::new(std::fs::File::create(std::env::var("OUT")?)?);
    for (n, c) in cases.iter().enumerate().filter(|(n, _)| n % of == part) {
        let rules = c["rules"].as_str().unwrap(); let forms: Vec<String> = c["forms"].as_array().unwrap().iter().map(|f| f.as_str().unwrap().into()).collect();
        let mut two = vec![];
        for eval in [Eval::Inverted, Eval::Engine] {
            two.push(match std::panic::AssertUnwindSafe(given(rules, &forms, eval)).catch_unwind().await { Err(_) => vec![("PANIC".into(), "PANIC".into())], Ok(Err(e)) => vec![(format!("ERR {e}"), format!("ERR {e}"))], Ok(Ok(v)) => v });
        }
        let ok = |v: &Vec<(String, String)>| !(v.len() == 1 && ["RULES", "ERR", "PANIC"].iter().any(|p| v[0].0.starts_with(p)));
        let differs: Vec<usize> = if ok(&two[0]) && ok(&two[1]) { (0..forms.len()).filter(|i| two[0][*i].0 != two[1][*i].0).collect() } else { vec![] };
        writeln!(out, "{}", serde_json::json!({"n": n, "rules": rules, "forms": forms, "ok": [ok(&two[0]), ok(&two[1])], "differs": differs,
            "inv": two[0].iter().map(|x| &x.1).collect::<Vec<_>>(), "eng": two[1].iter().map(|x| &x.1).collect::<Vec<_>>() }))?;
        out.flush()?;
    }
    Ok(())
}
