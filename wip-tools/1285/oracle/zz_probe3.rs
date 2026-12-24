#![allow(deprecated)]
#![cfg(not(target_arch = "wasm32"))]
use anyhow::Result;
use dialog_notation::live::Live;
use dialog_notation::{Analyzer, Step, answer, apply, check, stage};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_peer::{Peer, Session};
use dialog_repository::{Branch, Stack};
use dialog_storage::provider::storage::VolatileSpace;

fn fresh() -> Result<Analyzer> { Ok(Analyzer::new()?.with_policies(dialog_html::policies())) }
fn ids(text: &str) -> Result<Vec<String>> {
    let mut analyzer = fresh()?;
    let checked = check(&mut analyzer, text);
    let mut out: Vec<String> = checked.refusals().map(|r| format!("REFUSED {:?}", r.refusal)).collect();
    for step in checked.steps() {
        match step {
            Step::Deduce(rule) => out.push(format!("D {}", rule.this())),
            Step::Induce(rule) => out.push(format!("I {}", rule.this())),
            _ => {}
        }
    }
    Ok(out)
}
struct Book { op: Peer<VolatileSpace, Session>, branch: Branch, stack: Option<Stack>, analyzer: Analyzer }
impl Book {
    async fn open() -> Result<Self> {
        let (op, profile) = test_session_with_peer().await;
        let repo = test_repo(&op, &profile).await;
        let branch = repo.branch("main").open().perform(&op).await?;
        Ok(Book { op, branch, stack: None, analyzer: fresh()? })
    }
    fn live(&self) -> Live { match &self.stack { Some(s) => Live::over(s.clone()), None => Live::new(self.branch.clone()) } }
    async fn submit(&mut self, text: &str) -> Result<(Vec<String>, Vec<String>)> {
        let checked = check(&mut self.analyzer, text);
        if let Some(r) = checked.refusals().next() { anyhow::bail!("REFUSED {:?}", r.refusal.as_ref().map(|r| format!("{r:?}"))); }
        let answers = match &self.stack {
            None => apply(&self.branch, &checked, &self.op).await?.answers,
            Some(stack) => {
                let writes = checked.steps().iter().any(|s| !matches!(s, Step::Query(_) | Step::Subscribed(_)));
                if writes {
                    let (tx, _) = stage(stack.transaction(), &checked, &self.op).await?;
                    tx.commit().publish().perform(&self.op).await?;
                    self.branch.refresh(&self.op).await?;
                }
                answer(stack, &checked, &self.op).await
            }
        };
        let said = answers.diagnostics.iter().map(|d| d.message.clone()).collect();
        let mut rows = vec![];
        for form in answers.forms { rows.extend(form.answered?.iter().map(ToString::to_string)); }
        rows.sort();
        Ok((rows, said))
    }
    fn select(&mut self, text: &str) -> Result<dialog_notation::Query> {
        let checked = check(&mut self.analyzer.clone(), text);
        if let Some(r) = checked.refusals().next() { anyhow::bail!("{}", r.message); }
        checked.steps().iter().find_map(|s| match s { Step::Query(q) => Some((**q).clone()), _ => None }).ok_or_else(|| anyhow::anyhow!("no query"))
    }
}
async fn polled(standing: &mut dialog_notation::live::Standing, env: &Peer<VolatileSpace, Session>) -> Option<Vec<String>> {
    match standing.poll(env).await {
        Ok(Some(rows)) => { let mut r: Vec<String> = rows.iter().map(ToString::to_string).collect(); r.sort(); Some(r) }
        Ok(None) => None,
        Err(e) => Some(vec![format!("ERR {e:?}")]),
    }
}
/// the select read as cardinality one
fn single(q: &dialog_notation::Query) -> Result<dialog_query::ConceptQuery> {
    let mut query = q.select.clone();
    let mut shape = serde_json::to_value(&query.predicate)?;
    for field in shape["with"].as_object_mut().unwrap().values_mut() { field["cardinality"] = "one".into(); }
    query.predicate = serde_json::from_value(shape)?;
    Ok(query)
}
fn shown(rows: &[dialog_query::ConceptConclusion]) -> Vec<String> {
    let mut v: Vec<String> = rows.iter().map(|r| format!("{r:?}")).collect(); v.sort(); v
}
async fn scenario(name: &str, body: &str) -> Result<String> {
    let mut out = format!("## {name}\n");
    let mut book = Book::open().await?;
    let mut decl = String::new(); let mut filled = 0usize;
    let mut watches: Vec<(String, dialog_notation::live::Standing, Vec<String>)> = vec![];
    let mut ones: Vec<(String, dialog_query::ConceptQuery, dialog_repository::Subscription<dialog_query::ConceptQuery>)> = vec![];
    for part in body.split("\n---") {
        let part = part.trim();
        if part.is_empty() { continue }
        if let Some(text) = part.strip_prefix("!ids") {
            out += &format!("  ids of [{}]\n", text.trim().chars().take(200).collect::<String>().replace("\n"," "));
            for id in ids(&format!("{decl}\n{text}"))? { out += &format!("  {id}\n"); }
            continue;
        }
        if let Some(text) = part.strip_prefix("!one") {
            for text in text.lines().filter(|l| !l.trim().is_empty()) {
                let q = single(&book.select(&format!("{decl}\n{text}"))?)?;
                let mut s = match &book.stack { Some(k) => k.subscription(q.clone()), None => book.branch.subscribe(q.clone()) };
                s.poll(&book.op).await?;
                out += &format!("  one {text} => {:?}\n", shown(s.results()));
                ones.push((text.to_string(), q, s));
            }
            continue;
        }
        if let Some(text) = part.strip_prefix("!watch") {
            for text in text.lines().filter(|l| !l.trim().is_empty()) {
                let q = match book.select(&format!("{decl}\n{text}")) { Ok(q) => q, Err(e) => { out += &format!("  WATCH REFUSED {text}: {e:#}\n"); continue } };
                let mut standing = book.live().standing(&q)?;
                let rows = polled(&mut standing, &book.op).await.unwrap_or_default();
                out += &format!("  watch {text} => {rows:?}\n");
                watches.push((text.to_string(), standing, rows));
            }
            continue;
        }
        if let Some(text) = part.strip_prefix("!fill") {
            let mut w = text.split_whitespace(); let layer = w.next().unwrap(); let n: usize = w.next().unwrap().parse()?;
            for _ in 0..n {
                filled += 1;
                let forms: String = layer.split(',').map(|l| format!("(assert (n:99 :n/fill* {filled} :in {l})) ")).collect();
                if let Err(e) = book.submit(&format!("{decl}\n{forms}")).await { out += &format!("  FILL ERROR {e:#}\n"); break; }
            }
            continue;
        }
        if part == "!cold" { book.analyzer = fresh()?; out += "  cold\n"; continue; }
        if part == "!stack" { book.stack = Some(book.branch.stack().perform(&book.op).await?); out += "  stack\n"; continue; }
        if let Some(text) = part.strip_prefix("!decl") {
            decl = text.to_string();
            if let Err(e) = book.submit(text).await { out += &format!("  DECL ERROR {e:#}\n"); }
            continue;
        }
        let short: String = part.chars().take(400).collect();
        match tokio::time::timeout(std::time::Duration::from_secs(15), book.submit(&format!("{decl}\n{part}"))).await {
            Err(_) => { out += &format!("  [{short}] => TIMEOUT\n"); }
            Ok(Ok((rows, said))) => {
                out += &format!("  [{short}] => {rows:?}\n");
                for s in said { out += &format!("     said {s}\n"); }
            }
            Ok(Err(e)) => { out += &format!("  [{short}] => ERROR {}\n", format!("{e:#}").chars().take(330).collect::<String>()); }
        }
        for (text, q, s) in ones.iter_mut() {
            if let Err(e) = s.poll(&book.op).await { out += &format!("     ERR {text} {e:?}\n"); continue; }
            let mut f = match &book.stack { Some(k) => k.subscription(q.clone()), None => book.branch.subscribe(q.clone()) };
            f.poll(&book.op).await?;
            let (a, b) = (shown(s.results()), shown(f.results()));
            if a != b { out += &format!("     STALE1 {text}: standing {a:?} fresh {b:?}\n"); } else { out += &format!("     ok1 {text}: {b:?}\n"); }
        }
        for i in 0..watches.len() {
            let op = book.op.clone();
            let (text, standing, last) = &mut watches[i];
            if let Some(rows) = polled(standing, &op).await { *last = rows; }
            let q = book.select(&format!("{decl}\n{text}"))?;
            let mut fresh = book.live().standing(&q)?;
            let now = polled(&mut fresh, &op).await.unwrap_or_default();
            let set = |v: Vec<String>| { let mut v = v; v.sort(); v.dedup(); v };
            let (a, b) = (set(standing.left_out().iter().map(|x| format!("{x:?}")).collect()), set(fresh.left_out().iter().map(|x| format!("{x:?}")).collect()));
            if a != b { out += &format!("     REPORT {text}: standing {a:?} fresh {b:?}\n"); }
            if now != *last { out += &format!("     STALE {text}: standing {last:?} fresh {now:?}\n"); }
            else { out += &format!("     ok {text}: {now:?}\n"); }
        }
    }
    Ok(out)
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn probe() -> Result<()> {
    let text = std::fs::read_to_string(std::env::var("PROBE")?)?;
    let mut all = String::new();
    for part in format!("\n{text}").split("\n## ").filter(|p| !p.trim().is_empty()) {
        let (name, body) = part.split_once('\n').unwrap_or((part, ""));
        match scenario(name, body).await { Ok(s) => all += &s, Err(e) => all += &format!("## {name}\n  FAILED {e:#}\n") }
    }
    std::fs::write(std::env::var("PROBE_OUT")?, all)?;
    Ok(())
}
