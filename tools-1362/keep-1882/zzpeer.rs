//! A peer writes N rules over one keyed collection that do not stand with what is there; what the replica then takes for a read and a write.
#![allow(warnings)]
use anyhow::Result;
#[path = "../tests/support/session.rs"] mod session;
use session::Notebook;
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> { let n: usize = std::env::args().nth(1).unwrap().parse()?;
    let claims = "(claim (:best {text integer}) :app.best) (claim (:r/c integer) :xyz.r/c) (claim (:r/d* integer) :xyz.r/d) (claim (:p/key text) :xyz.p/key) (claim (:rule/quarantined* entity) :dialog.rule/quarantined)";
    let (mut here, mut peer) = Notebook::open_two().await?; for b in [&mut here, &mut peer] { b.submit(claims).await?; }
    here.submit(r#"(assert (p:1 :best {"x" 7})) (assert (p:1 :r/c 3)) (assert (p:1 :p/key "x"))"#).await?; here.submit(r#"(deduce (?p :r/d* ?v) (?p :best {"x" ?v}))"#).await?;
    let rule = std::env::var("RULE").unwrap_or(r#"(deduce (?p :best {"b@" ?v}) (?p :p/key ?k) (?p :best {?k ?v}) (unless (?p :best {"x" ?v})))"#.into());
    let mut rules = String::new(); for at in 0..n { rules += &rule.replace('@', &at.to_string()); rules.push('\n'); }
    let at = std::time::Instant::now(); let said = peer.submit(&rules).await; println!("n {n}: the peer's commit {:?} in {:?}", said.map(|_| "ok").map_err(|e| format!("{e:#}").chars().take(200).collect::<String>()), at.elapsed());
    here.branch.set_upstream(&peer.branch).perform(&here.operator).await?; let at = std::time::Instant::now(); here.branch.pull(dialog_repository::Download::MinimalRanges).perform(&here.operator).await?; println!("  pull {:?}", at.elapsed());
    for (what, text) in [("read of best", r#"(select (?p :best {?k ?v}))"#), ("the same again", r#"(select (?p :best {?k ?v}))"#), ("a write", "(assert (p:2 :r/c 4))"), ("read after it", r#"(select (?p :best {?k ?v}))"#), ("a rule more", "(deduce (?p :r/d* ?v) (?p :r/c ?v))"), ("read after it", r#"(select (?p :r/d* ?v))"#), ("set aside", "(select (?r :rule/quarantined* ?c))")] {
        let at = std::time::Instant::now(); let said = here.submit(text).await; let t = at.elapsed(); println!("  {what}: {} in {t:?}", match said { Ok((rows, _)) => format!("{} rows", rows.len()), Err(e) => format!("{e:#}").chars().take(160).collect() }); }
    Ok(()) }
