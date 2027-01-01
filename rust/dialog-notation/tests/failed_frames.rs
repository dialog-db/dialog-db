//! A page kept by frames on a replica that fetches what it reads: a poll
//! that fails, or that its host drops, gives no frame, and the next frame
//! says what it would have.

use anyhow::{Context as _, Result, bail};
use dialog_notation::apply;
use dialog_notation::compiler::check;
use dialog_notation::live::Live;
use dialog_notation::view::leveled::Leveled;
use dialog_notation::view::mount::{Frame, Mount, TextLog};
use dialog_notation::view::shape::Subscription;
use dialog_notation::{Analyzer, Step};
use dialog_repository::Branch;
use dialog_repository::helpers::{Counting, Failing};
use std::future::poll_fn;
use std::pin::pin;
use std::task::Poll;

#[path = "support/replicas.rs"]
mod replicas;
use replicas::{Env, Origin};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// A page of three lists that share nothing but the page.
const PAGE: &str = r#"
    (concept :page/title :the demo.page/title :as text)
    (concept :page/first :the demo.page/first :as text)
    (concept :page/second :the demo.page/second :as text)
    (concept :page/third :the demo.page/third :as text)
    (concept :page/body :the demo.page/body :as {:html any})
    (view/html (?p :page/body ?body)
      (?p :page/title ?title)
      (?p :page/first* ?a)
      (?p :page/second* ?b)
      (?p :page/third* ?c)
      (?body = [:div ?title ... (distinct [:b ?a]) ... (distinct [:i ?b]) ... (distinct [:u ?c])]))"#;

/// The lists of the page, each a relation of its own.
const LISTS: [&str; 3] = ["first", "second", "third"];

/// Where the page is written, and the page as its select keeps it.
struct Written {
    origin: Origin,
    analyzer: Analyzer,
    shown: Subscription,
}

impl Written {
    /// The page with a few rows of each list, among enough other facts that
    /// each list is in blocks of its own.
    async fn new() -> Result<Self> {
        Self::of(1, 1_500).await
    }

    /// As many `pages`, each with a row in each list, which holds `others`
    /// rows of other things.
    async fn of(pages: usize, others: usize) -> Result<Self> {
        let mut written = Self {
            origin: Origin::new().await?,
            analyzer: Analyzer::new()?.with_policies(dialog_html::policies()),
            shown: shown()?,
        };
        let mut text = format!("{PAGE}\n(assert (page:1 :page/title \"Page\"))");
        for at in 2..=pages {
            text += &format!("(assert (page:{at} :page/title \"Page\"))");
            for list in LISTS {
                text += &format!("(assert (page:{at} :page/{list}* \"{list} row\"))");
            }
        }
        for list in LISTS {
            for at in 0..others {
                text += &format!("(assert (other:{at} :page/{list}* \"{list} {at}\"))");
            }
        }
        written.submit(&text).await?;
        written.add("row").await?;
        Ok(written)
    }

    async fn submit(&mut self, text: &str) -> Result<()> {
        let checked = check(&self.analyzer, text);
        if let Some(refused) = checked.refusals().next() {
            bail!("refused: {} {:?}", refused.message, refused.path);
        }
        apply(
            &mut self.analyzer,
            &self.origin.branch,
            &checked,
            &self.origin.writer,
        )
        .await?;
        Ok(())
    }

    /// A row more in each list, saying `text`.
    async fn add(&mut self, text: &str) -> Result<()> {
        let rows = LISTS.map(|list| format!("(assert (page:1 :page/{list}* \"{list} {text}\"))"));
        self.submit(&rows.concat()).await
    }

    /// The page on a replica that holds none of its blocks.
    async fn page(&self) -> Result<Page> {
        let (reader, branch) = self.origin.replica().await?;
        let leveled = Live::new(branch.clone()).watch(&self.shown)?;
        Ok(Page {
            mount: Mount::new(leveled.chains().to_vec())?,
            log: TextLog::default(),
            reader,
            branch,
            leveled,
        })
    }
}

/// The select of the page.
fn shown() -> Result<Subscription> {
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let declared = check(&analyzer, PAGE);
    analyzer.applied(&declared);
    let checked = check(&analyzer, "(select (?p :page/body {:html ?body}))");
    if let Some(refused) = declared.refusals().chain(checked.refusals()).next() {
        bail!("refused: {} {:?}", refused.message, refused.path);
    }
    let shown = checked.steps().iter().find_map(|step| match step {
        Step::Subscribed(subscription) => Some((**subscription).clone()),
        _ => None,
    });
    shown.context("a select of a view")
}

/// A page kept on a replica, and what a host that applies each frame holds.
struct Page {
    reader: Env,
    branch: Branch,
    leveled: Leveled,
    mount: Mount,
    log: TextLog,
}

impl Page {
    fn draw(&mut self, frame: Frame) -> Result<String> {
        self.log.apply(&self.mount.apply(frame)?)?;
        Ok(self.log.render())
    }

    /// Poll once, and say whether that failed. A frame it gives is applied, as
    /// a host does: a poll that reads on without the block that failed gives
    /// one, and the next says only what changed since.
    async fn fails(&mut self, env: &Failing<Env>) -> Result<bool> {
        let polled = self.leveled.poll(env).await;
        let failed = polled.is_err();
        if let Ok(frame) = polled {
            self.draw(frame)?;
        }
        Ok(failed)
    }

    /// What the origin wrote since, read at the head.
    async fn pull(&self, written: &Written) -> Result<()> {
        let origin = &written.origin;
        (origin.branch.push().perform(&origin.writer).await?).context("push")?;
        (self
            .branch
            .pull(dialog_repository::Download::MinimalRanges)
            .perform(&self.reader)
            .await?)
            .context("pull")?;
        Ok(())
    }
}

/// What the whole page is, with a row of each text of `texts` in each list.
async fn drawn(written: &Written) -> Result<String> {
    let mut page = written.page().await?;
    let frame = page.leveled.poll(&page.reader).await?;
    let whole = page.draw(frame)?;
    for list in LISTS {
        assert!(whole.contains(&format!("{list} row")), "{whole}");
    }
    Ok(whole)
}

/// Each block the page reads fails once. The host polls again and applies the
/// frames it is given, and holds the page, whichever list could not be read
/// and whatever the others had said: at the first frame, and at one of what
/// changed.
#[dialog_common::test]
async fn it_says_after_a_failed_poll_what_that_poll_had_read() -> Result<()> {
    let mut written = Written::new().await?;
    let whole = drawn(&written).await?;
    let page = &mut written.page().await?;
    let env = Failing::new(page.reader.clone());
    page.leveled.poll(&env).await?;
    let mut failed = 0;
    for block in env.asked() {
        let mut page = written.page().await?;
        let env = Failing::new(page.reader.clone());
        env.fail(block);
        failed += usize::from(page.fails(&env).await?);
        env.heal();
        let frame = page.leveled.poll(&env).await?;
        assert_eq!(page.draw(frame)?, whole);
        assert!(page.leveled.poll(&env).await?.is_empty());
    }
    assert!(failed >= LISTS.len(), "{failed} polls failed");

    let mut pages = Vec::new();
    for _ in 0..=env.asked().len() + 8 {
        let mut page = written.page().await?;
        let frame = page.leveled.poll(&page.reader).await?;
        assert_eq!(page.draw(frame)?, whole);
        pages.push(page);
    }
    written.add("more").await?;
    let whole = drawn(&written).await?;
    let mut first = pages.pop().context("a page")?;
    first.pull(&written).await?;
    let env = Failing::new(first.reader.clone());
    first.leveled.poll(&env).await?;
    let mut failed = 0;
    for (block, mut page) in env.asked().into_iter().zip(pages) {
        page.pull(&written).await?;
        let env = Failing::new(page.reader.clone());
        env.fail(block);
        failed += usize::from(page.fails(&env).await?);
        env.heal();
        let frame = page.leveled.poll(&env).await?;
        assert_eq!(page.draw(frame)?, whole);
    }
    assert!(failed > 0);
    Ok(())
}

/// A host drops a poll at each place it can wait. The next frame says what
/// the dropped one would have, at the first frame and at one of what changed.
#[dialog_common::test]
async fn it_says_after_a_dropped_poll_what_that_poll_had_read() -> Result<()> {
    let mut written = Written::new().await?;
    let before = drawn(&written).await?;
    let mut changed = Vec::new();
    for waits in 0.. {
        let mut page = written.page().await?;
        let env = Counting::new(page.reader.clone()).late();
        let ended = dropped_after(waits, &mut page.leveled, &env).await?;
        if let Some(frame) = ended {
            assert_eq!(page.draw(frame)?, before);
            break;
        }
        let frame = page.leveled.poll(&env).await?;
        assert_eq!(page.draw(frame)?, before, "dropped after {waits} waits");
        changed.push(page);
    }
    assert!(changed.len() > LISTS.len(), "{} waits", changed.len());

    written.add("more").await?;
    let whole = drawn(&written).await?;
    for (waits, mut page) in changed.into_iter().enumerate() {
        page.pull(&written).await?;
        let env = Counting::new(page.reader.clone()).late();
        let frame = match dropped_after(waits, &mut page.leveled, &env).await? {
            Some(frame) => frame,
            None => page.leveled.poll(&env).await?,
        };
        assert_eq!(page.draw(frame)?, whole, "dropped after {waits} waits");
    }
    Ok(())
}

/// A poll of `leveled`, dropped the `waits`th time it waits; its frame where
/// it ends before.
async fn dropped_after(
    waits: usize,
    leveled: &mut Leveled,
    env: &Counting<Env>,
) -> Result<Option<Frame>> {
    let mut poll = pin!(leveled.poll(env));
    let mut waited = 0;
    let ended = poll_fn(|context| match poll.as_mut().poll(context) {
        Poll::Ready(frame) => Poll::Ready(Some(frame)),
        Poll::Pending if waited == waits => Poll::Ready(None),
        Poll::Pending => {
            waited += 1;
            Poll::Pending
        }
    })
    .await;
    Ok(ended.transpose()?)
}

/// A page names one entity, and its lists hold rows of many others. Its first
/// frame looks up the rows of the page: it doesn't read a list from its start
/// while it waits to know how many entities the page names.
#[dialog_common::test]
async fn it_reads_the_lists_of_one_page_by_the_page() -> Result<()> {
    // Three waves of one block each.
    let (waves, fetches) = first_frame(&Written::new().await?, 1).await?;
    assert!(waves <= 3, "{waves} waves, {fetches} fetches");
    assert!(fetches <= 3, "{waves} waves, {fetches} fetches");
    Ok(())
}

/// So it does where the view draws more pages than are always looked up at
/// once, and the lists are long beside them.
#[dialog_common::test]
async fn it_reads_long_lists_by_the_pages_that_are_drawn() -> Result<()> {
    let (waves, fetches) = first_frame(&Written::of(24, 1_500).await?, 24).await?;
    assert!(waves <= 3, "{waves} waves, {fetches} fetches");
    assert!(fetches <= 4, "{waves} waves, {fetches} fetches");
    Ok(())
}

/// The same over 12,000 rows in each list, where reading the lists from their starts
/// fetches some 70 blocks. Native only: the browser takes long to write them, and the test
/// above holds there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_very_long_lists_by_the_pages_that_are_drawn() -> Result<()> {
    let (waves, fetches) = first_frame(&Written::of(24, 12_000).await?, 24).await?;
    assert!(waves <= 4, "{waves} waves, {fetches} fetches");
    assert!(fetches <= 4, "{waves} waves, {fetches} fetches");
    Ok(())
}

/// The waves and the fetches of the first frame of the view on a replica that
/// holds nothing, once it has drawn the rows of its `pages` and no others.
async fn first_frame(written: &Written, pages: usize) -> Result<(u64, u64)> {
    let mut page = written.page().await?;
    let env = Counting::new(page.reader.clone());
    let frame = page.leveled.poll(&env).await?;
    let drawn = page.draw(frame)?;
    for list in LISTS {
        assert_eq!(
            drawn.matches(&format!(": {list} row}}")).count(),
            pages,
            "{drawn}"
        );
        assert!(!drawn.contains(&format!("{list} 0")), "{drawn}");
    }
    Ok((env.fetch_chain(), env.fetched_blocks().0))
}
