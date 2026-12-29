#![allow(deprecated, dead_code)]
//! Submits each line of the first file, a form a line, saying what is refused,
//! then the lines of the second: `> doc` submits, `= select` draws its markup.
use anyhow::Result;
use dialog_html::{Html, StringHost};
use dialog_notation::view::policy::{Policies, UI};
#[path = "../tests/support/session.rs"]
mod session;
use session::Notebook;

/// The policies of tonk's pages: the hyphenated attributes its own elements
/// take, as `listed.txt` lists them, an element and its attributes a line.
fn policies() -> Result<Policies> {
    let mut html = Html::default();
    for line in include_str!("listed.txt").lines() {
        let mut words = line.split_whitespace();
        if let Some(element) = words.next() {
            html = html.listing(element, words)?;
        }
    }
    Ok(Policies::new().with(UI, html))
}

#[tokio::main(flavor = "multi_thread")]
async fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let mut notebook = Notebook::open_with(policies()?).await?;
    let library = std::fs::read_to_string(&args[1])?;
    for (at, line) in library.lines().enumerate() {
        if let Err(error) = notebook.submit(line).await {
            println!("REFUSED form {}: {}\n   {error:#}", at + 1, line.chars().take(110).collect::<String>());
        }
    }
    for line in std::fs::read_to_string(&args[2])?.lines() {
        if let Some(doc) = line.strip_prefix("> ") {
            if let Err(error) = notebook.submit(doc).await {
                println!("ERR {doc}: {error:#}");
            }
        } else if let Some(select) = line.strip_prefix("= ") {
            match notebook.page(select, StringHost::default()).await {
                Err(error) => println!("{select}\n    ERR {error:#}"),
                Ok(mut page) => {
                    let frame = notebook.frame(&mut page).await;
                    println!("{select}\n    {}", page.html.host().html());
                    if let Err(error) = frame {
                        println!("    ERR {error:#}");
                    }
                }
            }
        }
    }
    Ok(())
}
