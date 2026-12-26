//! Times one rule under other names of the relations it reads (#1190).
//!
//! `NAMES` names `f/a`, `f/b`, `f/c` and `f/d`, one letter each
//! (`abcd`, `abzy`, `yzab`, `zyba`, `bacd`, `mnqp`), and `CASE` what is stored:
//! `plain` (the first two reads alone), `few` (one fact of each of the other
//! two) or `many` (one for each thing).
//!
//! NAMES=abcd CASE=few cargo run --release -p dialog-notation --example premise_names
#![allow(deprecated)]
use anyhow::Result;
use dialog_query::query::Output as _;
#[path = "../tests/support/session.rs"]
mod session;
use session::Notebook;
/// The most memory the process held.
fn peak() -> String {
    let s = std::fs::read_to_string("/proc/self/status").unwrap();
    s.lines()
        .find(|l| l.starts_with("VmHWM"))
        .unwrap()
        .to_string()
}
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let case = std::env::var("CASE").unwrap_or("few".into());
    let size: usize = std::env::var("SIZE").ok().and_then(|n| n.parse().ok()).unwrap_or(1000); let mut book = Notebook::open().await?;
    let mut facts = String::from(
        "(claim (:k/n* natural) :x.k/n)\n(claim (:f/a* entity) :x.f/a)\n(claim (:f/b* entity) :x.f/b)\n(claim (:f/d* entity) :x.f/d)\n(claim (:f/c* entity) :x.f/c)\n(assert (x:1 :k/n* 1))\n",
    );
    for at in 0..size + 1 {
        facts += &format!("(assert (x:1 :f/a* a:{at}))\n");
    }
    for at in 0..size {
        facts += &format!("(assert (x:1 :f/b* b:{at}))\n");
    }
    let mut more = "";
    if case != "plain" {
        more = "(?p :f/d* ?c) (?q :f/c* ?c)";
    }
    if case == "few" {
        facts += "(assert (a:7 :f/d* c:1))\n(assert (b:5 :f/c* c:1))\n";
    }
    if case == "many" {
        for at in 0..size + 1 {
            facts += &format!("(assert (a:{at} :f/d* c:{at}))\n");
        }
        for at in 0..size {
            facts += &format!(
                "(assert (b:{at} :f/c* c:{}))\n",
                if at == 5 { 7 } else { 100_000 + at }
            );
        }
    }
    let names: Vec<char> = std::env::var("NAMES")
        .unwrap_or("abcd".into())
        .chars()
        .collect();
    let named = |text: &str| {
        let mut out = text.to_string();
        for (at, from) in "abcd".chars().enumerate() {
            out = out.replace(&format!("f/{from}"), &format!("f/#{at}"));
        }
        for (at, to) in names.iter().enumerate() {
            out = out.replace(&format!("f/#{at}"), &format!("f/{to}"));
        }
        out
    };
    let facts = named(&facts);
    book.submit(&facts).await?;
    book.submit(&named(&format!("(deduce (?x :k/n* ?m) (?x :k/n* ?n) (?n < 3) ({{:of ?n :with 1}} math/sum ?m) (?x :f/a* ?p) (?x :f/b* ?q) {more})"))).await?;
    let before = peak();
    let start = std::time::Instant::now();
    let query = book.select("(select (?x :k/n* ?v))")?;
    let _standing = dialog_notation::live::Live::new(book.branch.clone()).standing(&query)?;
    let rows = book
        .branch
        .query()
        .select(query.select.clone())
        .perform(&book.operator)
        .try_vec()
        .await?;
    println!(
        "{names:?} {case}: {} rows in {:?}, before {before}, after {}",
        rows.len(),
        start.elapsed(),
        peak()
    );
    Ok(())
}
