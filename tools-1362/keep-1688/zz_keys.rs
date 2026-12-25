#![allow(warnings)]
use anyhow::{Context as _, Result};
use dialog_corpus::{Changes, Entity, Statement as _};
use dialog_notation::live::Live;
use dialog_notation::{Analyzer, check, apply::stage};
use dialog_repository::{LayerDeclaration, LayerType, CommitError};
#[path = "support/session.rs"]
mod session;
use session::Notebook;
async fn write(n: &mut Notebook, stack: &Option<dialog_repository::Stack>, an: &mut Analyzer, text: &str) -> Result<()> {
  if let Some(stack) = stack {
    let c = check(an, text); if let Some(r) = c.refusals().next() { anyhow::bail!("refused {}", r.message); }
    let (t, _) = stage(stack.transaction(), an, &c, &n.operator).await?; an.applied(&c);
    t.commit().publish().perform(&n.operator).await?;
  } else { n.submit(text).await?; }
  Ok(())
}
async fn run(block: &str) -> Result<()> {
  let mut lines = block.lines(); let name = lines.next().unwrap_or(""); println!("## {name}");
  let layers = name.contains("layers"); let mut n = Notebook::open().await?; let mut an = Analyzer::new()?;
  let mut stack = None; let mut subs = vec![]; let mut step = 0;
  for l in lines { let (k, t) = l.split_once(' ').unwrap_or((l, "")); match k {
    "C" => { n.submit(t).await?; let c = check(&an, t); an.applied(&c); }
    "S" => { if layers { let mut own = Changes::new(); for at in 1..3 { LayerDeclaration::new(format!("memory:layer-{at}").parse::<Entity>()?, LayerType::Branch).assert(&mut own); }
        n.branch.transact(async |tx| Ok::<_, CommitError>(tx.integrate(own.clone()))).perform(&n.operator).await?; n.branch.refresh(&n.operator).await?;
        stack = Some(n.branch.stack().perform(&n.operator).await?); } }
    "F" => { write(&mut n, &stack, &mut an, t).await.context("facts")?; }
    "R" => { let r: Result<()> = async {
        n.submit(t).await?; if stack.is_some() { let c = check(&an, t); an.applied(&c); n.branch.refresh(&n.operator).await?; }
        let id = t.split(" :q/").nth(1).unwrap().split('*').next().unwrap().to_string();
        let sel = format!("(select (?hh :q/{id}* ?v{}))", if layers { " :in _" } else { "" });
        let q = n.select(&sel)?;
        let (st, sub) = match &stack { Some(s) => (Live::over(s.clone()).standing(&q)?, s.subscription(q.select.clone()).counting()), None => (Live::new(n.branch.clone()).standing(&q)?, n.branch.subscribe(q.select.clone()).counting()) };
        subs.push((id, q, st, sub, t.to_string())); Ok(()) }.await; if let Err(e) = r { println!("REFUSED {} {t}", format!("{e:#}").replace('\n', " ").chars().take(200).collect::<String>()); } }
    "P" | "L" => { if k == "L" { step += 1; if let Err(e) = write(&mut n, &stack, &mut an, t).await { println!("NOWRITE {step} {e:#}"); } }
      if let Some(s) = &stack { s.settle(&n.operator).await?; } else { n.branch.refresh(&n.operator).await?; }
      for (id, q, st, sub, _) in subs.iter_mut() {
        let r = sub.poll(&n.operator).await.map(|_| ());
        let mut rows = vec![]; for r in sub.results().iter() { rows.push(q.row(r)?.to_string()); } rows.sort();
        println!("A {step} {id} read {:?} {} {}", sub.rows_read().unwrap_or(0), if let Err(e) = r { format!("ERR {e:#}") } else { "ok".into() }, rows.join(" ; ")); } }
    _ => {} } }
  Ok(())
}
#[tokio::test]
async fn zz_keys() -> Result<()> { let text = std::fs::read_to_string(std::env::var("PROGRAMS")?)?;
  for b in text.split("\n==\n") { if b.trim().is_empty() { continue; } if let Err(e) = run(b).await { println!("FAILED {e:#}"); } } println!("ENDALL"); Ok(()) }
