#![allow(warnings)]
//! FILE: `# n`, `D document`, `K select` (kept), `W write` (then every kept one is polled and asked anew).
use anyhow::Result;
#[path = "support/session.rs"] mod session;
use session::Notebook;
#[tokio::test(flavor = "multi_thread")]
async fn zz_rec() -> Result<()> {
    let text = std::fs::read_to_string(std::env::var("REC")?)?; let mut nb = None; let mut kept: Vec<(String, dialog_repository::Subscription<dialog_query::ConceptQuery>, u64)> = vec![]; let mut dead = false;
    for l in text.lines() { let (k, r) = l.split_at(1); let r = r.trim();
        match k {
            "#" => { println!("# {r}"); nb = Some(Notebook::open().await?); kept.clear(); dead = false; }
            _ if dead => {}
            "D" => { if let Err(e) = nb.as_mut().unwrap().submit(r).await { println!("REFUSED {e:#}"); dead = true; } }
            "K" => { match nb.as_mut().unwrap().counted(r) { Ok((_, _, s)) => kept.push((r.into(), s, 0)), Err(e) => { println!("REFUSED {e:#}"); dead = true; } } }
            "W" => { let nb = nb.as_mut().unwrap(); if let Err(e) = nb.submit(r).await { println!("REFUSED write {e:#}"); dead = true; continue; } nb.branch.refresh(&nb.operator).await?;
                for (at, (sel, s, had)) in kept.iter_mut().enumerate() {
                    let e = s.poll(&nb.operator).await.err(); let now = s.rows_read().unwrap_or(0) as u64; let read = now - *had; *had = now;
                    let mut held: Vec<String> = s.results().iter().map(|r| format!("{} {}", r.entity(), format!("{:?}", r.view(&sel[sel.find(":h/").unwrap()+3..sel.find('*').unwrap()])))).collect(); held.sort(); held.dedup();
                    let anew = nb.submit(sel).await; let mut rows = match anew { Ok(a) => a.0, Err(e) => vec![format!("ERR {e:#}")] }; rows.sort();
                    println!("{at} reads {read} err {e:?} held {} rows {}", held.len(), rows.join(" ")); println!("H {}", held.join(" ")); } }
            _ => {} } }
    Ok(())
}
