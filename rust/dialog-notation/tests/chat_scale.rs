//! The chat, `fixtures/chat.clj`, at scale: two channels, one of 512
//! messages and one of 10,000, each written out of the order of its
//! log's keys, and a page on each whose window holds 50 keys. A page's
//! window answers exactly the messages between its keys, in key order,
//! whatever the channel's length; an empty channel answers nothing until
//! its first post. What a page reads from the store to open its window
//! and to move it is counted and pinned, and so are the nodes its
//! transcript draws: the drawing is the same at 512 and at 10,000
//! messages, and the read is not, since the page's select reads its
//! channel's whole log (see
//! `it_counts_what_a_page_reads_and_draws_to_page_at_512_and_10_000`).
//! `tests/chat.rs` runs the chat at the size of a few posts.

#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Result, anyhow, ensure};
use dialog_query::ConceptConclusion;
use dialog_repository::Subscription;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// The chat.
const CHAT: &str = include_str!("fixtures/chat.clj");

/// The keys a window holds.
const WIDTH: usize = 50;

/// The messages one submit writes.
const BATCH: usize = 2_000;

/// A stride coprime with 512 and with 10,000: the `j`th message written
/// is the one at key `j * STRIDE` modulo the channel's length, so the
/// messages go in out of the order of their keys.
const STRIDE: usize = 7_919;

/// The channels, each with the page that shows it and its length.
const CHANNELS: [(&str, &str, usize); 2] = [
    ("channel:small", "page:small", 512),
    ("channel:large", "page:large", 10_000),
];

/// The key of the `n`th entry of a log: fixed width, so keys order as
/// the numbers do.
fn key(n: usize) -> String {
    format!("n{n:05}")
}

/// The author of the `n`th message, by name.
fn author(n: usize) -> &'static str {
    ["ada", "bob", "cy"][n % 3]
}

/// A notebook holding the chat, three people, the two channels written
/// in full and an empty one, each opened on a page of its own.
async fn scaled() -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    let (_, said) = notebook.submit(CHAT).await?;
    ensure!(said.is_empty(), "{said:?}");
    let mut setup = String::from(
        r#"(person:ada :person/name "ada")
           (person:bob :person/name "bob")
           (person:cy :person/name "cy")
           (:chat/create {:channel channel:empty :name "empty" :position "a"})
           (:chat/open {:page page:empty :channel channel:empty})"#,
    );
    for (channel, page, _) in CHANNELS {
        let name = channel.trim_start_matches("channel:");
        setup.push_str(&format!(
            r#"
           (:chat/create {{:channel {channel} :name "{name}" :position "a"}})
           (:chat/open {{:page {page} :channel {channel}}})"#
        ));
    }
    let (_, said) = notebook.submit(&setup).await?;
    ensure!(said.is_empty(), "{said:?}");
    for (channel, _, length) in CHANNELS {
        let name = channel.trim_start_matches("channel:");
        let written: Vec<usize> = (0..length).map(|j| j * STRIDE % length).collect();
        for batch in written.chunks(BATCH) {
            let mut document = String::new();
            for &n in batch {
                let message = format!("message:{name}-{n:05}");
                document.push_str(&format!(
                    "({message} :message/channel {channel} :message/author person:{} \
                     :message/text \"message {n}\")\n({channel} :channel/log {{\"{}\" {message}}})\n",
                    author(n),
                    key(n),
                ));
            }
            let (_, said) = notebook.submit(&document).await?;
            ensure!(said.is_empty(), "{said:?}");
        }
    }
    Ok(notebook)
}

/// Move `page`'s window to the keys from `from` up to `to`.
async fn scroll(notebook: &mut Notebook, page: &str, from: usize, to: usize) -> Result<()> {
    let (_, said) = notebook
        .submit(&format!(
            r#"(:chat/scroll {{:page {page} :from "{}" :to "{}"}})"#,
            key(from),
            key(to)
        ))
        .await?;
    ensure!(said.is_empty(), "{said:?}");
    Ok(())
}

/// The row `:chat/visible*` answers on `page` for the `n`th message.
fn visible(page: &str, n: usize) -> String {
    format!(
        r#"({page} :chat/visible* {{:author "{}" :key "{}" :text "message {n}"}})"#,
        author(n),
        key(n)
    )
}

/// The key a row of `:chat/visible*` answers.
fn key_of(row: &str) -> String {
    row.split_once(r#":key ""#)
        .and_then(|(_, rest)| rest.split_once('"'))
        .map(|(key, _)| key.to_string())
        .unwrap_or_default()
}

/// The keys of the lines of a transcript, in the order it draws them.
fn drawn_keys(transcript: &str) -> Vec<String> {
    transcript
        .split(r#":data-key ""#)
        .skip(1)
        .filter_map(|rest| rest.split_once('"').map(|(key, _)| key.to_string()))
        .collect()
}

/// A page whose window holds 50 keys answers exactly the 50 messages
/// between them, in key order, as `:chat/visible*` and as the page's
/// transcript, in a channel of 512 messages and in one of 10,000, each
/// written out of key order. A channel opened on a page with nothing
/// posted answers nothing, and its first post appears.
#[dialog_common::test]
async fn it_answers_a_window_of_fifty_in_key_order_at_512_and_10_000() -> Result<()> {
    let mut notebook = scaled().await?;
    for (_, page, length) in CHANNELS {
        let from = length / 2;
        scroll(&mut notebook, page, from, from + WIDTH).await?;
        let mut rows = notebook
            .submit(&format!("(select ({page} :chat/visible* ?v))"))
            .await?
            .0;
        rows.sort_by_key(|row| key_of(row));
        let expected: Vec<String> = (from..from + WIDTH).map(|n| visible(page, n)).collect();
        assert_eq!(rows, expected, "{page}");
        let [transcript] = notebook
            .submit(&format!("(select ({page} :chat/transcript {{:html ?h}}))"))
            .await?
            .0
            .try_into()
            .map_err(|found| anyhow!("one transcript: {found:?}"))?;
        let keys: Vec<String> = (from..from + WIDTH).map(key).collect();
        assert_eq!(drawn_keys(&transcript), keys, "{page}");
    }

    scroll(&mut notebook, "page:empty", 0, 99_999).await?;
    assert_eq!(
        notebook
            .submit("(select (page:empty :chat/visible* ?v))")
            .await?
            .0,
        Vec::<String>::new()
    );
    let (_, said) = notebook
        .submit(
            r#"(:chat/post {:channel channel:empty :text "first" :page page:empty :nonce "1"
                            :author person:ada :time 10 :position "n00000"})"#,
        )
        .await?;
    ensure!(said.is_empty(), "{said:?}");
    assert_eq!(
        notebook
            .submit("(select (page:empty :chat/visible* ?v))")
            .await?
            .0,
        [r#"(page:empty :chat/visible* {:author "ada" :key "n00000" :text "first"})"#]
    );
    Ok(())
}

/// The rows a counting subscription has read so far.
fn read(subscription: &Subscription<dialog_query::ConceptQuery>) -> Result<usize> {
    subscription
        .rows_read()
        .ok_or_else(|| anyhow!("a counting subscription counts"))
}

/// What one step of paging cost and changed: the rows read from the
/// store, and the rows the page gained and lost.
#[derive(Debug, PartialEq)]
struct Step {
    read: usize,
    asserted: usize,
    retracted: usize,
}

/// Poll `subscription` once the branch is current, as a page's frame
/// does, and say what the poll read and changed.
async fn step(
    notebook: &Notebook,
    subscription: &mut Subscription<dialog_query::ConceptQuery>,
) -> Result<(Step, Vec<ConceptConclusion>)> {
    notebook.branch.refresh(&notebook.operator).await?;
    let before = read(subscription)?;
    let delta = subscription
        .poll(&notebook.operator)
        .await?
        .ok_or_else(|| anyhow!("the window moved, and the poll says nothing moved"))?;
    Ok((
        Step {
            read: read(subscription)? - before,
            asserted: delta.asserted.len(),
            retracted: delta.retracted.len(),
        },
        delta.asserted,
    ))
}

/// The steps of paging a page of `channel` through its window, each
/// counted: opening the window at 200, moving it by one key, moving it
/// to the adjacent window and moving it back. The page's select is kept
/// standing as a page keeps it, and its subscription counts what it
/// reads.
async fn paged(notebook: &mut Notebook, page: &str) -> Result<[Step; 4]> {
    let start = 200;
    scroll(notebook, page, start, start + WIDTH).await?;
    let (query, _standing, mut subscription) =
        notebook.counted(&format!("(select ({page} :chat/visible* ?v))"))?;
    let (opened, rows) = step(notebook, &mut subscription).await?;
    let mut answered: Vec<String> = rows
        .iter()
        .map(|row| Ok(query.row(row)?.to_string()))
        .collect::<Result<_>>()?;
    answered.sort_by_key(|row| key_of(row));
    assert_eq!(
        answered,
        (start..start + WIDTH)
            .map(|n| visible(page, n))
            .collect::<Vec<_>>()
    );
    scroll(notebook, page, start + 1, start + 1 + WIDTH).await?;
    let (by_one, _) = step(notebook, &mut subscription).await?;
    scroll(notebook, page, start + 1 + WIDTH, start + 1 + 2 * WIDTH).await?;
    let (adjacent, _) = step(notebook, &mut subscription).await?;
    scroll(notebook, page, start + 1, start + 1 + WIDTH).await?;
    let (back, _) = step(notebook, &mut subscription).await?;
    Ok([opened, by_one, adjacent, back])
}

/// The nodes one frame of a page's transcript draws, by what the ops do:
/// made, given new content, placed, and taken out with every node under
/// each.
#[derive(Debug, Default, PartialEq)]
struct Drawn {
    created: usize,
    set: usize,
    placed: usize,
    removed: usize,
}

/// What `ops` draw.
fn drawn(ops: &[dialog_html::wire::WireOp]) -> Drawn {
    use dialog_html::wire::WireOp;
    let mut drawn = Drawn::default();
    for op in ops {
        match op {
            WireOp::Begin { .. } => {}
            WireOp::Create { .. } => drawn.created += 1,
            WireOp::Set { .. } => drawn.set += 1,
            WireOp::Place { .. } => drawn.placed += 1,
            WireOp::Remove { dropped, .. } => drawn.removed += dropped.len(),
        }
    }
    drawn
}

/// The frames of `page`'s transcript, `:chat/transcript`, drawn on a
/// wire host through the same steps as [`paged`]: the first frame of the
/// window at 200, then a move by one key, to the adjacent window and
/// back.
async fn drawn_paged(notebook: &mut Notebook, page: &str) -> Result<[Drawn; 4]> {
    use dialog_html::wire::WireHost;
    let start = 200;
    scroll(notebook, page, start, start + WIDTH).await?;
    let mut view = notebook
        .page(
            &format!("(select ({page} :chat/transcript {{:html ?h}}))"),
            WireHost::new(),
        )
        .await?;
    let mut frames = Vec::new();
    notebook.frame(&mut view).await?;
    frames.push(drawn(&view.html.host_mut().take()));
    for (from, to) in [
        (start + 1, start + 1 + WIDTH),
        (start + 1 + WIDTH, start + 1 + 2 * WIDTH),
        (start + 1, start + 1 + WIDTH),
    ] {
        scroll(notebook, page, from, to).await?;
        notebook.frame(&mut view).await?;
        frames.push(drawn(&view.html.host_mut().take()));
    }
    frames
        .try_into()
        .map_err(|frames| anyhow!("four frames: {frames:?}"))
}

/// What a page reads to page through a channel: a window of 50 keys,
/// opened, moved by one key, moved to the adjacent window and moved
/// back, in a channel of 512 messages and in one of 10,000. The window
/// is facts on the page, in `session:`, so a scroll is a write and the
/// page's standing select of `:chat/visible*` reads again by a poll.
///
/// It is not bounded by the window: each step reads the whole log of the
/// page's channel, one row per entry, and 154 rows besides to open and
/// 156 to move, whatever the step. The scan is of the channel's log
/// entries, the attribute prefix `xyz.chat.channel.log/` with the
/// channel bound and no attribute range. The notation lowers
/// `(?c :channel/log {?k ?m})` to an attribute premise of the collection
/// (`"the": {"domain": …, "keyed": "dictionary"}` with `"key": ?k`), and
/// the engine takes a key range from a variable bound earlier in the
/// row, the window's `?lo` and `?hi`, only for a concept premise that
/// reads the collection as a field (`relative_cost` in
/// `dialog-query/src/planner.rs`, `ConceptQuery::relative_bounds`):
/// the attribute premise is read whole, and the comparisons filter it.
/// Each move evaluates the select again, so it costs what opening does.
///
/// The transcript's drawing is bounded, the same at both lengths: its
/// first frame makes the 50 lines' nodes, a move by one key makes one
/// line and takes one out, and a move to the adjacent window replaces
/// the 50.
///
/// The numbers pinned are what the engine reads and draws today; a
/// change that makes paging cheaper or dearer shows here.
#[dialog_common::test]
async fn it_counts_what_a_page_reads_and_draws_to_page_at_512_and_10_000() -> Result<()> {
    let mut notebook = scaled().await?;
    let small = paged(&mut notebook, "page:small").await?;
    let large = paged(&mut notebook, "page:large").await?;
    let step = |read, asserted, retracted| Step {
        read,
        asserted,
        retracted,
    };
    assert_eq!(
        small,
        [
            step(666, 50, 0),
            step(668, 1, 1),
            step(668, 50, 50),
            step(668, 50, 50)
        ],
        "512"
    );
    assert_eq!(
        large,
        [
            step(10_154, 50, 0),
            step(10_156, 1, 1),
            step(10_156, 50, 50),
            step(10_156, 50, 50)
        ],
        "10,000"
    );
    // One row more for each entry more of the log, at every step: the
    // scan of the whole log.
    for (small, large) in small.iter().zip(&large) {
        assert_eq!(large.read - small.read, 10_000 - 512);
    }

    let small = drawn_paged(&mut notebook, "page:small").await?;
    let large = drawn_paged(&mut notebook, "page:large").await?;
    // A line is five nodes, its item, two spans and their texts; the
    // channel's section, heading and list are five more.
    let frame = |made, gone| Drawn {
        created: made,
        set: 0,
        placed: made,
        removed: gone,
    };
    let expected = [frame(255, 0), frame(5, 5), frame(250, 250), frame(250, 250)];
    assert_eq!(small, expected, "512");
    assert_eq!(large, expected, "10,000");
    Ok(())
}
