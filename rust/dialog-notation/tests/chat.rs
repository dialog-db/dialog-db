//! The chat fixture, `fixtures/chat.clj`: sapling's chat in the notation.
//! What the analyzer and the view plans refuse of it, what its commands
//! write, and how many rows a window of a channel's log reads.

#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::{Analyzer, compile, parse};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CHAT: &str = include_str!("fixtures/chat.clj");

/// Each refusal of a document, from the analyzer and from compiling what
/// it analyzed, in the author's terms.
fn refusals(text: &str) -> Result<Vec<String>> {
    let analysis = Analyzer::new()?.analyze(&parse(text)?);
    let mut refused: Vec<String> = analysis
        .diagnostics
        .iter()
        .filter_map(|diagnostic| diagnostic.refusal.as_ref().map(ToString::to_string))
        .collect();
    for tree in &analysis.analyzed {
        if let Err(error) = compile(tree) {
            refused.push(error.to_string());
        }
    }
    Ok(refused)
}

/// What the notation refuses of the chat, said so that it shows.
#[dialog_common::test]
fn it_reports_what_the_chat_is_refused() -> Result<()> {
    let refused = refusals(CHAT)?;
    for refusal in &refused {
        println!("REFUSED: {refusal}");
    }
    println!("REFUSED COUNT: {}", refused.len());
    Ok(())
}

/// A create makes a channel with its first entry; a post adds a message
/// after it, and counts it; an open shows the channel on a page.
#[dialog_common::test]
async fn it_creates_posts_and_opens() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let (_, diagnostics) = notebook.submit(CHAT).await?;
    for diagnostic in &diagnostics {
        println!("DIAGNOSTIC: {}", diagnostic.message);
    }
    notebook
        .submit(
            r#"(assert (chat/person person:1 name: "ada"))
               (assert (chat/create channel: channel:general name: "general"))"#,
        )
        .await?;
    println!(
        "AFTER CREATE: {:?}",
        notebook
            .submit("(select (chat/channel channel:general name: ?n head: ?h last: ?l))")
            .await?
            .0
    );
    notebook
        .submit(
            r#"(assert (chat/post channel: channel:general text: "hello" page: page:1
                                  nonce: "1" author: person:1 time: 10))"#,
        )
        .await?;
    notebook
        .submit(
            r#"(assert (chat/post channel: channel:general text: "again" page: page:1
                                  nonce: "2" author: person:1 time: 11))"#,
        )
        .await?;
    notebook
        .submit("(assert (chat/open page: page:1 channel: channel:general))")
        .await?;
    for asked in [
        "(select (chat/channel channel:general name: ?n head: ?h last: ?l))",
        "(select (chat/log channel:general key: ?k message: ?m))",
        "(select (chat/message ?m channel: channel:general author: ?a time: ?t text: ?x))",
        "(select (chat/page page:1 channel: ?c))",
    ] {
        println!("{asked}\n  {:?}", notebook.submit(asked).await?.0);
    }
    Ok(())
}
