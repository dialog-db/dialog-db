//! Runs the cases of a file: `D` submits, `S` selects, `V` keeps a view drawn, `W` keeps a select.
use anyhow::Result;
use dialog_html::StringHost;
#[path = "support/session.rs"]
mod session;
use session::{Notebook, Page};
struct Kept { text: String, page: Page<StringHost> }
struct Stood { text: String, standing: dialog_notation::live::Standing, answers: Vec<String> }
async fn draw(n: &mut Notebook, text: &str) -> Result<Page<StringHost>> { let mut p = n.page(text, StringHost::default()).await?; n.frame(&mut p).await?; Ok(p) }
async fn stand(n: &mut Notebook, text: &str) -> Result<Stood> { let q = n.select(text)?; Ok(Stood { text: text.into(), standing: dialog_notation::live::Live::new(n.branch.clone()).standing(&q)?, answers: vec![] }) }
async fn poll(n: &Notebook, s: &mut Stood) -> Result<Vec<String>> { if let Some(a) = s.standing.poll(&n.operator).await? { s.answers = a.iter().map(ToString::to_string).collect(); s.answers.sort(); } Ok(s.answers.clone()) }
async fn case(lines: &[&str]) -> Result<()> {
    let mut n = Notebook::open().await?; let mut kept: Vec<Kept> = vec![]; let mut stood: Vec<Stood> = vec![];
    for line in lines { let (op, text) = line.split_at(1); let text = text.trim();
        match op {
            "D" => { match n.submit(text).await { Ok((_, d)) if d.is_empty() => {}, Ok((_, d)) => println!("REFUSED {text} :: {}", d.iter().map(|d| d.message.clone()).collect::<Vec<_>>().join(" / ")), Err(e) => println!("REFUSED {text} :: {e:#}") }
                for k in &mut kept { n.frame(&mut k.page).await?; let live = k.page.html.host().html(); let anew = draw(&mut n, &k.text).await?.html.host().html(); println!("{} {}", if live == anew { "live" } else { "LIVEDIFF" }, live); if live != anew { println!("  anew {anew}"); } }
                for k in &mut stood { let live = poll(&n, k).await?; let mut a = stand(&mut n, &k.text).await?; let anew = poll(&n, &mut a).await?; let mut asked = n.submit(&k.text).await?.0; asked.sort(); println!("{} {}", if live == anew && live == asked { "stand" } else { "LIVEDIFF" }, live.join(" ; ")); if live != anew || live != asked { println!("  anew {} asked {}", anew.join(" ; "), asked.join(" ; ")); } } }
            "S" => match n.submit(text).await { Ok((a, d)) => println!("= {}{}", a.join(" ; "), d.iter().map(|d| format!(" !! {}", d.message)).collect::<String>()), Err(e) => println!("= !! {e:#}") },
            "V" => match draw(&mut n, text).await { Ok(page) => { println!("view {}", page.html.host().html()); kept.push(Kept { text: text.into(), page }) }, Err(e) => println!("view !! {e:#}") },
            "W" => match stand(&mut n, text).await { Ok(mut s) => { let a = poll(&n, &mut s).await?; println!("stand {}", a.join(" ; ")); stood.push(s) }, Err(e) => println!("stand !! {e:#}") },
            _ => {} } }
    Ok(())
}
#[dialog_common::test]
async fn zz_run() -> Result<()> {
    let Ok(file) = std::env::var("CASES") else { return Ok(()) }; let all = std::fs::read_to_string(file)?;
    for one in all.split("#case ").skip(1) { let lines: Vec<&str> = one.lines().collect(); println!("\n## {}", lines[0]); if let Err(e) = case(&lines[1..]).await { println!("FAILED {e:#}"); } }
    Ok(())
}
