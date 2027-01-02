//! What a live query reads when a fact changes that every row it keeps, or
//! none, is derived through: no more than a few times the cheaper of the
//! join that finds the rows and one evaluation of the query, whichever that
//! is, and whatever was read before.

use anyhow::Result;
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Step};
use dialog_query::ConceptQuery;
use dialog_repository::Subscription;
use tokio::task::unconstrained;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// Items with a key, two of them on, in lists of four with a rank, and a
/// window `w:1` over either.
const CLAIMS: &str = r#"
    (concept :i/key :the xyz.i/key :as integer)
    (concept :i/body :the xyz.i/body :as text)
    (concept :i/a :the xyz.i/a :as text)
    (concept :i/v :the xyz.i/v :as text)
    (concept :i/list :the xyz.i/list :as entity)
    (concept :l/rank :the xyz.l/rank :as integer)
    (concept :l/body :the xyz.l/body :as text)
    (concept :w/lo :the xyz.w/lo :as integer)
    (concept :w/hi :the xyz.w/hi :as integer)
    (concept :w/pre :the xyz.w/pre :as text)
    (concept :o/fix :the xyz.o/fix :as entity)
    (concept :o/fixn :the xyz.o/fixn :as text)
    (concept :o/shown :the xyz.o/shown :as text)"#;

/// The items in the window, as what one named page has.
const PAGE: &str = r#"
    (rule (deduce (p:1 :o/fix* ?i))
      (w:1 :w/lo ?lo) (w:1 :w/hi ?hi) (?i :i/key ?k)
      (?lo <= ?k) (?k < ?hi) (?i :i/body _))
    (?p :o/fix* ?i)"#;

/// The items whose note is the body of one the page shows.
const SHOWN_BY_PAGE: &str = r#"
    (concept :o/row :the xyz.o/row :as {:k integer :b text})
    (rule (deduce (p:1 :o/fixn* ?b))
      (w:1 :w/lo ?lo) (w:1 :w/hi ?hi) (?i :i/key ?k)
      (?lo <= ?k) (?k < ?hi) (?i :i/body ?b))
    (rule (deduce (?i :o/row* {:k ?k :b ?b}))
      (?i :i/key ?k) (?i :i/a ?b) (p:1 :o/fixn* ?b))
    (?i :o/row* {:k ?k :b ?b})"#;

/// The items whose body the page does not show.
const HIDDEN_BY_PAGE: &str = r#"
    (concept :o/row :the xyz.o/row :as {:k integer :b text})
    (rule (deduce (p:1 :o/fixn* ?b))
      (w:1 :w/lo ?lo) (w:1 :w/hi ?hi) (?i :i/key ?k)
      (?lo <= ?k) (?k < ?hi) (?i :i/body ?b))
    (rule (deduce (?i :o/row* {:k ?k :b ?b}))
      (?i :i/key ?k) (?i :i/body ?b) (unless (p:1 :o/fixn* ?b)))
    (?i :o/row* {:k ?k :b ?b})"#;

/// The items that are on, each with one setting: few, and found by a query
/// that begins with every item.
const FEW_OF_MANY: &str = r#"
    (concept :o/row :the xyz.o/row :as {:k integer :b text})
    (rule (deduce (?i :o/row* {:k ?k :b ?b}))
      (w:1 :w/pre ?p) (?i :i/v "on") (?i :i/key ?k) (?i :i/body ?b))
    (query (deduce (my:row :my/row* {:i ?i :k ?k})) (?i :i/key ?k) (?i :i/a ?a) (?i :o/row* {:k ?k :b ?b}))"#;

/// The same rows, by a query that begins with the few.
const FEW_FIRST: &str = r#"
    (concept :o/row :the xyz.o/row :as {:k integer :b text})
    (rule (deduce (?i :o/row* {:k ?k :b ?b}))
      (w:1 :w/pre ?p) (?i :i/key ?k) (?i :i/body ?b))
    (query (deduce (my:row :my/row* {:i ?i})) (?i :i/v "on") (?i :i/a ?a) (?i :o/row* {:k ?k :b ?b}))"#;

/// The items of the lists in a window over the lists.
const LISTS: &str = r#"
    (concept :o/row :the xyz.o/row :as {:k integer :b text :n text})
    (rule (deduce (?l :o/shown ?t))
      (w:1 :w/lo ?lo) (w:1 :w/hi ?hi) (?l :l/rank ?r)
      (?lo <= ?r) (?r < ?hi) (?l :l/body ?t))
    (rule (deduce (?i :o/row* {:k ?k :b ?t :n ?n}))
      (?i :i/key ?k) (?i :i/a ?n) (?i :i/list ?l) (?l :o/shown ?t))
    (?i :o/row* {:k ?k :b ?t :n ?n})"#;

/// A query kept live beside the branch it reads.
struct Kept {
    notebook: Notebook,
    query: ConceptQuery,
    live: Subscription<ConceptQuery>,
}

fn item(n: usize) -> String {
    let on = if n < 2 { "on" } else { "off" };
    let list = n / 4;
    format!(
        r#"(assert (item:{n} :i/key {n})) (assert (item:{n} :i/body "b{n}"))
           (assert (item:{n} :i/a "b{n}")) (assert (item:{n} :i/v "{on}"))
           (assert (item:{n} :i/list list:{list}))
           (assert (list:{list} :l/rank {list})) (assert (list:{list} :l/body "l{list}"))"#
    )
}

impl Kept {
    async fn open(text: &str, items: usize) -> Result<Self> {
        let mut notebook = Notebook::open().await?;
        for from in (0..items).step_by(100) {
            let text: Vec<String> = (from..items.min(from + 100)).map(item).collect();
            let head = if from == 0 { CLAIMS } else { "" };
            notebook
                .submit(&format!("{head}\n{}", text.join("\n")))
                .await?;
        }
        notebook
            .submit(r#"(assert (w:1 :w/lo 10)) (assert (w:1 :w/hi 16)) (assert (w:1 :w/pre "p"))"#)
            .await?;
        let analyzer = Analyzer::new()?;
        let checked = check(&analyzer, &format!("{CLAIMS}\n{text}"));
        let refused: Vec<_> = checked.refusals().map(|refused| &refused.message).collect();
        assert!(refused.is_empty(), "{refused:?}");
        let query = checked
            .steps()
            .iter()
            .find_map(|step| match step {
                Step::Query(query) => Some((**query).clone()),
                _ => None,
            })
            .expect("a select");
        let rules: Vec<&str> = text.split("(select").collect();
        notebook.submit(rules[0]).await?;
        // The rule that derives what is selected, where there is one, is
        // written for this query, and stands beside it on the overlay.
        for rule in query.laid.iter().chain(&query.rule) {
            notebook.branch.overlay().assert(rule)?;
        }
        let query = query.select;
        let live = notebook.branch.subscribe(query.clone()).counting();
        let mut kept = Kept {
            notebook,
            query,
            live,
        };
        kept.poll().await?;
        Ok(kept)
    }

    /// Polls, and says how many rows that read. What is kept is what the
    /// query answers asked afresh.
    ///
    /// Every 128 steps or so tokio makes a task wait for its next turn,
    /// though what it asked for is there. A read then sets out on its first
    /// row meanwhile, as it does over a store it has to wait for, and may
    /// drop that row and read it again. Where in a poll this falls says
    /// nothing of what the poll reads, so here the task is never made to wait.
    async fn poll(&mut self) -> Result<usize> {
        let before = self.live.rows_read().unwrap_or(0);
        unconstrained(self.live.poll(&self.notebook.operator)).await?;
        let read = self.live.rows_read().unwrap_or(0) - before;
        let mut fresh = self.notebook.branch.subscribe(self.query.clone());
        fresh.poll(&self.notebook.operator).await?;
        let (kept, fresh) = (self.live.results(), fresh.results());
        assert_eq!(kept.len(), fresh.len());
        assert!(fresh.iter().all(|row| kept.contains(row)));
        Ok(read)
    }

    /// The rows that the poll after `text` reads.
    async fn after(&mut self, text: &str) -> Result<usize> {
        self.notebook.submit(text).await?;
        self.poll().await
    }
}

/// Moves the window to begin at `at`.
fn moved(at: usize) -> String {
    format!("(assert (w:1 :w/lo {at})) (assert (w:1 :w/hi {}))", at + 6)
}

/// A rule about one named page is derived again only where a change reaches
/// it: an item appended outside its window, or moved outside it, reads the
/// few rows that say so, however many items there are. So does what
/// another rule reads of the page.
#[dialog_common::test]
async fn it_reads_little_for_a_change_a_named_page_does_not_show() -> Result<()> {
    // A change the page does not show can still be one of an item the last
    // rule derives, which then reads the page's items once.
    let page = [[2, 3], [2, 3]];
    let beside = [[213, 214], [813, 814]];
    // The four rows of the item appended are read once more, to weigh the way
    // it is answered by, however many items there are.
    let hidden = [[217, 214], [817, 814]];
    for (text, pinned) in [
        (PAGE, page),
        (SHOWN_BY_PAGE, beside),
        (HIDDEN_BY_PAGE, hidden),
    ] {
        let mut read = Vec::new();
        for items in [200, 800] {
            let mut kept = Kept::open(text, items).await?;
            read.push([
                kept.after(&item(items + 50)).await?,
                kept.after(&format!("(assert (item:150 :i/key {}))", items + 90))
                    .await?,
            ]);
        }
        assert_eq!(read, pinned, "{text}");
    }
    Ok(())
}

/// A move of a named page's window reads the items once. It read them for
/// each side of each bound before, 4,042 rows.
#[dialog_common::test]
async fn it_reads_the_items_once_for_a_move_of_a_named_page_s_window() -> Result<()> {
    let mut kept = Kept::open(PAGE, 800).await?;
    let mut read = Vec::new();
    for at in 11..14 {
        read.push(kept.after(&moved(at)).await?);
    }
    assert_eq!(read, [835, 857, 879]);
    Ok(())
}

/// Every row is derived through one setting, and few items are kept. One
/// evaluation begins with the few, whichever part says which they are, and
/// reads less than the join. Where the join is the cheaper,
/// `it_answers_a_window_over_lists_the_cheaper_way` holds it.
#[dialog_common::test]
async fn it_answers_a_changed_setting_the_cheaper_way() -> Result<()> {
    // Where the rule says which items are kept, the first poll tries the join,
    // and now and then a poll finds out whether the other way still is the
    // cheaper. Where the query says it, one evaluation reads the facts of the
    // few rows alone. The join cannot be cheaper, and is not tried.
    for (text, read_by_each, tried) in [(FEW_OF_MANY, 18, 31), (FEW_FIRST, 13, 13)] {
        for items in [200, 800] {
            let mut kept = Kept::open(text, items).await?;
            let mut read = Vec::new();
            for at in 0..20 {
                let changed = format!("(assert (w:1 :w/pre \"p{at}\"))");
                read.push(kept.after(&changed).await?);
            }
            let mut pinned = [read_by_each; 20];
            (pinned[0], pinned[16]) = (tried, tried);
            assert_eq!(read, pinned, "{items} items: {text}");
        }
    }
    Ok(())
}

/// The items of a window over their lists: the join reads less than an
/// evaluation that begins with every item, and is what answers a move, also
/// while the items grow to many times what the first evaluation read.
#[dialog_common::test]
async fn it_answers_a_window_over_lists_the_cheaper_way() -> Result<()> {
    let mut kept = Kept::open(LISTS, 400).await?;
    let mut read = Vec::new();
    for at in 20..40 {
        read.push(kept.after(&moved(at)).await?);
    }
    let mut pinned = [877; 20];
    // The first move leaves two lists of the first window and enters one.
    (pinned[0], pinned[16]) = (1_052, 1_756);
    assert_eq!(read, pinned);
    let mut read = Vec::new();
    for round in 0..6 {
        let more: Vec<String> = (400 + round * 400..800 + round * 400).map(item).collect();
        kept.after(&more.join("\n")).await?;
        read.push(kept.after(&moved(50 + round)).await?);
    }
    // The third move reads more than the first evaluation of all did, so the
    // whole evaluation is tried, up to a limit, and the join found to be the
    // cheaper still: once, for six times the items.
    assert_eq!(read, [1_452, 1_677, 5_111, 2_477, 2_877, 3_277]);
    Ok(())
}
