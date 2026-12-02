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

use dialog_corpus::Value;
use dialog_notation::{Plan, Step};
use dialog_query::ConceptQuery;
use dialog_repository::Subscription;

/// The width of a window, in messages: sapling's K, a 1000px box of 20px
/// lines.
const WIDTH: usize = 50;

/// The keys of a log of `count` messages, in order: each a position after
/// the last, as `dialog/position` derives one for each post.
fn keys(count: usize) -> Result<Vec<String>> {
    use dialog_corpus::position::{self, Bias, Position};
    let mut keys = Vec::with_capacity(count);
    let mut last: Option<Position> = None;
    for at in 0..count {
        let bias = Bias::derive(format!("message:{at}").as_bytes());
        let next = match &last {
            Some(last) => position::insert(&bias, last..),
            None => position::insert(&bias, ..),
        }
        .map_err(|error| anyhow::anyhow!("{error}"))?;
        keys.push(next.as_str().to_string());
        last = Some(next);
    }
    Ok(keys)
}

fn entity(uri: &str) -> Result<Value> {
    let [tree] = parse(uri)?
        .try_into()
        .map_err(|_| anyhow::anyhow!("one form"))?;
    match tree {
        dialog_notation::Syntax::Constant(value) => Ok(value),
        other => Err(anyhow::anyhow!("{other} is no entity")),
    }
}

/// The plan `asked` compiles to, after `documents`.
fn plan_of(documents: &[&str], asked: &str) -> Result<Plan> {
    let text = format!("{}\n{asked}", documents.join("\n"));
    let analysis = Analyzer::new()?.analyze(&parse(&text)?);
    if let Some(refusal) = analysis
        .diagnostics
        .iter()
        .find_map(|diagnostic| diagnostic.refusal.as_ref())
    {
        return Err(anyhow::anyhow!("{refusal}"));
    }
    for tree in &analysis.analyzed {
        if let [Step::View(plan)] = compile(tree)?.as_slice() {
            return Ok((**plan).clone());
        }
    }
    Err(anyhow::anyhow!(
        "{asked} is no query whose answer is markup"
    ))
}

/// A channel with `size` messages in its log, a person who wrote them, and
/// a page that shows the channel.
async fn seeded(size: usize, keys: &[String]) -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CHAT).await?;
    notebook
        .submit(
            r#"(assert (chat/person person:1 name: "ada"))
               (assert (chat/channel channel:general name: "general" head: 0 last: ""))
               (assert (chat/page page:1 channel: channel:general))"#,
        )
        .await?;
    for chunk in (0..size).collect::<Vec<_>>().chunks(500) {
        let mut text = String::new();
        for &at in chunk {
            text.push_str(&format!(
                "(assert (chat/message message:{at} channel: channel:general author: person:1 time: {at} text: \"message {at}\"))\n(assert (chat/log channel:general key: \"{}\" message: message:{at}))\n",
                keys[at]
            ));
        }
        notebook.submit(&text).await?;
    }
    Ok(notebook)
}

/// Each layer of `plan` that has a query, subscribed and counting, with
/// its rule laid in the branch's overlay.
fn subscribed(
    notebook: &Notebook,
    plan: &Plan,
    entity: &Value,
) -> Result<Vec<(usize, Subscription<ConceptQuery>)>> {
    let mut layers = Vec::new();
    for layer in 0..plan.layers.len() {
        if plan.layers[layer].conditions.is_empty() {
            continue;
        }
        let query = plan.query(layer, Some(entity))?;
        if let Some(rule) = &query.rule {
            notebook.branch.overlay().assert(rule.clone())?;
        }
        layers.push((
            layer,
            notebook.branch.subscribe(query.select.clone()).counting(),
        ));
    }
    Ok(layers)
}

/// Polls each layer, and gives the rows each answered and the rows of the
/// store each has read so far.
async fn polled(
    notebook: &Notebook,
    layers: &mut [(usize, Subscription<ConceptQuery>)],
) -> Result<Vec<(usize, usize, usize)>> {
    let mut read = Vec::new();
    for (layer, subscription) in layers.iter_mut() {
        let answered = match subscription.poll(&notebook.operator).await? {
            Some(delta) => delta.asserted.len(),
            None => 0,
        };
        read.push((
            *layer,
            answered,
            subscription
                .rows_read()
                .ok_or_else(|| anyhow::anyhow!("a counting subscription counts"))?,
        ));
    }
    Ok(read)
}

/// The rows a page reads, form (a): the window held as facts on the page,
/// one standing view of the page, and a scroll a command that moves the
/// window. First read, a scroll by one row, and a scroll by a page.
#[dialog_common::test]
async fn it_measures_a_window_held_as_facts() -> Result<()> {
    for size in [512, 10_000] {
        let keys = keys(size + 2 * WIDTH)?;
        let mut notebook = seeded(size, &keys).await?;
        let lower = size / 2;
        notebook
            .submit(&format!(
                "(assert (chat/window page:1 from: \"{}\" to: \"{}\"))",
                keys[lower],
                keys[lower + WIDTH]
            ))
            .await?;
        let plan = plan_of(&[CHAT], "(select (chat/ui ?p is: ?ui))")?;
        let page = entity("page:1")?;
        let mut layers = subscribed(&notebook, &plan, &page)?;
        let first = polled(&notebook, &mut layers).await?;
        println!("FACTS {size} first (layer, answered, read): {first:?}");
        for (moved, by) in [("row", 1), ("page", WIDTH)] {
            let before = polled(&notebook, &mut layers).await?;
            notebook
                .submit(&format!(
                    "(assert (chat/scroll page: page:1 from: \"{}\" to: \"{}\"))",
                    keys[lower + by],
                    keys[lower + by + WIDTH]
                ))
                .await?;
            let after = polled(&notebook, &mut layers).await?;
            let delta: Vec<(usize, usize, usize)> = after
                .iter()
                .zip(&before)
                .map(|(a, b)| (a.0, a.1, a.2 - b.2))
                .collect();
            println!("FACTS {size} scroll by a {moved} (layer, answered, read): {delta:?}");
            notebook
                .submit(&format!(
                    "(assert (chat/scroll page: page:1 from: \"{}\" to: \"{}\"))",
                    keys[lower],
                    keys[lower + WIDTH]
                ))
                .await?;
            polled(&notebook, &mut layers).await?;
        }
    }
    Ok(())
}

/// The rows a segment reads, form (b): sapling's. Each window is a query
/// of its own whose bounds are constants, written as the renderer writes
/// the rule of a segment, and a scroll opens the query of the next
/// window. Its first read is what the scroll costs.
#[dialog_common::test]
async fn it_measures_a_segment_with_constant_bounds() -> Result<()> {
    for size in [512, 10_000] {
        let keys = keys(size + 2 * WIDTH)?;
        let notebook = seeded(size, &keys).await?;
        let lower = size / 2;
        let channel = entity("channel:general")?;
        for (label, from) in [
            ("first", lower),
            ("scroll by a row", lower + 1),
            ("scroll by a page", lower + WIDTH),
        ] {
            let name = format!("chat/segment-{from}");
            let segment = format!(
                "(query ({name} ?c is: {{?k ?line}})
                   (chat/log ?c key: ?k message: ?m)
                   (<= \"{}\" : ?k)
                   (< ?k : \"{}\")
                   (chat/message ?m author: ?a text: ?x ...)
                   (chat/person ?a name: ?name)
                   (view ?line [:li {{:class \"chat-line\" :data-key ?k}} ?name ?x]))",
                keys[from],
                keys[from + WIDTH]
            );
            let plan = plan_of(&[CHAT, &segment], &format!("(select ({name} ?c is: ?s))"))?;
            let mut layers = subscribed(&notebook, &plan, &channel)?;
            let read = polled(&notebook, &mut layers).await?;
            println!("SEGMENT {size} {label} (layer, answered, read): {read:?}");
        }
    }
    Ok(())
}
