//! What a window over a keyed list reads: the entries of the window, however
//! its bounds are written, whatever names the list, and in whichever order
//! the premises are written. The answers are those the comparisons keep.

use anyhow::{Context as _, Result, ensure};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// The entries of each list.
const ENTRIES: usize = 300;
/// The lists, each with a page of its own.
const LISTS: usize = 3;

const CLAIMS: &str = "
(concept :l/log :the eg.l.log :as {text entity})
(concept :l/name :the eg.l/name :as text)
(concept :l/owner :the eg.l/owner :as entity)
(concept :o/name :the eg.o/name :as text)
(concept :m/text :the eg.m/text :as text)
(concept :m/in :the eg.m/in :as entity)
(concept :p/log :the eg.p/log :as entity)
(concept :p/logs :the eg.p/logs :as entity)
(concept :p/from :the eg.p/from :as text)
(concept :p/to :the eg.p/to :as text)
(concept :p/at :the eg.p/at :as natural)
";

/// A list of messages for each page, whose window is ten entries from the
/// hundredth.
async fn lists() -> Result<Notebook> {
    let mut book = Notebook::open().await?;
    book.submit(CLAIMS).await?;
    for list in 0..LISTS {
        let entries: String = (0..ENTRIES)
            .map(|entry| {
                format!(
                    "(assert (m:{list}-{entry} :m/text \"text {entry}\" :m/in log:{list}))
                     (assert (log:{list} :l/log {{\"n{}\" m:{list}-{entry}}}))\n",
                    1_000 + entry
                )
            })
            .collect();
        book.submit(&entries).await?;
        book.submit(&format!(
            "(assert (log:{list} :l/name \"log {list}\" :l/owner own:{list}))
             (assert (own:{list} :o/name \"own {list}\"))
             (assert (page:{list} :p/log log:{list} :p/at 100
                      :p/from \"n1100\" :p/to \"n1110\"))
             (assert (page:all :p/logs* log:{list}))"
        ))
        .await?;
    }
    Ok(book)
}

const ENTRY: &str = "(?c :l/log {?k ?m})";
const FROM: &str = "(?k >= \"n1100\")";
const TO: &str = "(?k < \"n1110\")";
const TEXT: &str = "(?m :m/text ?x)";

/// Orders of `n` premises: every one of up to four, and otherwise as
/// written, reversed, and a spread of the rest.
fn orders(n: usize) -> Vec<Vec<usize>> {
    let written: Vec<usize> = (0..n).collect();
    if n <= 4 {
        let mut orders = vec![vec![]];
        for _ in 0..n {
            orders = orders
                .into_iter()
                .flat_map(|order: Vec<usize>| {
                    (0..n)
                        .filter(|at| !order.contains(at))
                        .map(|at| [order.clone(), vec![at]].concat())
                        .collect::<Vec<_>>()
                })
                .collect();
        }
        return orders;
    }
    let mut seed = 7_u64;
    let shuffled = (0..14).map(|_| {
        let mut order = written.clone();
        for at in (1..n).rev() {
            seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
            order.swap(at, (seed >> 33) as usize % (at + 1));
        }
        order
    });
    let reversed = written.iter().rev().copied().collect();
    [written.clone(), reversed]
        .into_iter()
        .chain(shuffled)
        .collect()
}

/// The rows a first poll of the window `premises` write reads, and the
/// answers it gives, in every order of the premises.
async fn read(
    book: &mut Notebook,
    name: &str,
    premises: &[&str],
    expected: usize,
    most: usize,
) -> Result<()> {
    for (at, order) in orders(premises.len()).into_iter().enumerate() {
        let body: Vec<&str> = order.iter().map(|at| premises[*at]).collect();
        let body = body.join(" ");
        book.submit(&format!(
            "(concept :q/{name}-{at} :the demo.q/{name}-{at} :as {{:k text}})
                              (rule (deduce (?m :q/{name}-{at}* {{:k ?k}})) {body})"
        ))
        .await?;
        let (_, _standing, mut live) =
            book.counted(&format!("(select (?m :q/{name}-{at}* ?v))"))?;
        book.branch.refresh(&book.operator).await?;
        let delta = live.poll(&book.operator).await?.context("a first answer")?;
        ensure!(
            delta.asserted.len() == expected,
            "{name}: {} answers, not {expected}, of {body}",
            delta.asserted.len()
        );
        let rows = live.rows_read().context("counted")?;
        ensure!(
            rows <= most,
            "{name}: {rows} rows, at most {most}, of {body}"
        );
    }
    Ok(())
}

/// A window whose bounds are written out reads its entries and their
/// messages, beside what names the list. It read the whole list, or every
/// list.
#[dialog_common::test]
async fn it_reads_a_window_alone_whose_bounds_are_written_out() -> Result<()> {
    let mut book = lists().await?;
    let book = &mut book;
    read(
        book,
        "named",
        &["(log:0 :l/log {?k ?m})", FROM, TO, TEXT],
        10,
        20,
    )
    .await?;
    let mirrored = [
        "(log:0 :l/log {?k ?m})",
        "(\"n1100\" <= ?k)",
        "(\"n1110\" > ?k)",
        TEXT,
    ];
    read(book, "mirrored", &mirrored, 10, 20).await?;
    let by_name = ["(?c :l/name \"log 0\")", ENTRY, FROM, TO, TEXT];
    read(book, "by-name", &by_name, 10, 22).await?;
    let by_owner = [
        "(?o :o/name \"own 0\")",
        "(?c :l/owner ?o)",
        ENTRY,
        FROM,
        TO,
        TEXT,
    ];
    read(book, "by-owner", &by_owner, 10, 24).await?;
    let by_page = ["(page:0 :p/log ?c)", ENTRY, FROM, TO, TEXT];
    read(book, "by-page", &by_page, 10, 21).await?;
    let any_page = ["(?p :p/log ?c)", ENTRY, FROM, TO, TEXT];
    read(book, "any-page", &any_page, 30, 63).await?;
    let many = ["(page:all :p/logs* ?c)", ENTRY, FROM, TO, TEXT];
    read(book, "many", &many, 30, 63).await?;
    // The member's own relation names the list: it is read of the window's
    // members, not of every message.
    let by_member = ["(?m :m/in ?c)", ENTRY, FROM, TO, TEXT];
    read(book, "by-member", &by_member, 30, 120).await?;
    // Nothing names the list: the window of each, each entry's cell read
    // once more for its winner.
    read(book, "any-list", &[ENTRY, FROM, TO, TEXT], 30, 90).await
}

/// A window of one key, given by `=`.
#[dialog_common::test]
async fn it_reads_one_entry_alone_whose_key_is_written_out() -> Result<()> {
    let mut book = lists().await?;
    let key = "(?k = \"n1100\")";
    read(
        &mut book,
        "named",
        &["(log:0 :l/log {?k ?m})", key, TEXT],
        1,
        2,
    )
    .await?;
    let any_page = ["(?p :p/log ?c)", ENTRY, key];
    read(&mut book, "any-page", &any_page, 3, 9).await
}

/// A window whose bounds are facts, or are computed from one, is read once
/// they are known: a chain of formulas that gives a bound comes before the
/// list, whichever is written first.
#[dialog_common::test]
async fn it_reads_a_window_alone_whose_bounds_are_facts_or_computed() -> Result<()> {
    let mut book = lists().await?;
    let held = [
        "(?p :p/log ?c)",
        "(?p :p/from ?a)",
        "(?p :p/to ?b)",
        ENTRY,
        "(?k >= ?a)",
        "(?k < ?b)",
        TEXT,
    ];
    read(&mut book, "held", &held, 30, 69).await?;
    let mixed = [
        "(?p :p/log ?c)",
        "(?p :p/from ?a)",
        ENTRY,
        "(?k >= ?a)",
        TO,
        TEXT,
    ];
    read(&mut book, "mixed", &mixed, 30, 66).await?;
    let computed = [
        "(?p :p/log ?c)",
        "(?p :p/at ?n)",
        "({:of ?n :with 1000} math-sum ?i)",
        "({:of ?n :with 1010} math-sum ?j)",
        "({:value ?i} text-from ?s)",
        "({:value ?j} text-from ?t)",
        "({:first \"n\" :second ?s} text-concatenate ?a)",
        "({:first \"n\" :second ?t} text-concatenate ?b)",
        ENTRY,
        "(?k >= ?a)",
        "(?k < ?b)",
        TEXT,
    ];
    read(&mut book, "computed", &computed, 30, 66).await
}

/// What names the list and what bounds it may have nothing to do with each
/// other. The list is not read once for each pair of the two, nor whole for a
/// message whose key is known: that is looked up by the message. A filter on
/// the messages does not come before what computes the bound either.
#[dialog_common::test]
async fn it_reads_no_list_once_for_each_pair() -> Result<()> {
    let mut book = lists().await?;
    book.submit(
        "(concept :u/reads :the eg.u/reads :as entity) (concept :m/key :the eg.m/key :as text)",
    )
    .await?;
    let users: String = (0..20)
        .map(|at| {
            format!(
                "(assert (user:{at} :u/reads* log:0))
                 (assert (m:0-{at} :m/key \"n{}\"))",
                1_000 + at
            )
        })
        .collect();
    book.submit(&users).await?;
    let apart = ["(?u :u/reads* ?c)", "(?m :m/key ?a)", ENTRY, "(?k > ?a)"];
    read(&mut book, "apart", &apart, 0, 60).await?;
    let filtered = [
        "(log:0 :l/log {?k ?m})",
        "(page:0 :p/at ?n)",
        "({:of ?n :with 1000} math-sum ?i)",
        "({:value ?i} text-from ?s)",
        "({:first \"n\" :second ?s} text-concatenate ?a)",
        "(?k >= ?a)",
        "(?k < \"n1110\")",
        TEXT,
        "(?x < \"text 2\")",
    ];
    read(&mut book, "filtered", &filtered, 10, 25).await
}

/// Two lists whose keys are compared with each other: neither waits for the
/// other, nor is every message read before them. One is read by its written
/// bound, and the other from each key of it.
#[dialog_common::test]
async fn it_reads_two_windows_compared_with_each_other_before_what_they_hold() -> Result<()> {
    let mut book = lists().await?;
    let pair = [
        "(log:0 :l/log {?k ?m})",
        "(log:1 :l/log {?j ?n})",
        FROM,
        "(?j >= ?k)",
        "(?j < \"n1110\")",
        TEXT,
    ];
    read(&mut book, "pair", &pair, 10, 320).await
}

/// A bound that could be no key, or that orders among keys as a text and not
/// as a name would, gives the answers its comparison keeps and no others: the
/// range read is never narrower.
#[dialog_common::test]
async fn it_answers_as_the_comparison_does_whatever_the_bound() -> Result<()> {
    let keys = ["a", "a-b", "a.b", "a1", "ab", "b", "m", "z"];
    let long = "m".repeat(300);
    let bounds = [
        "", " ", "a", "a b", "a-", "a/b", "ab", "m", &long, "é", "z", "zz", "~", "B",
    ];
    type Keeps = fn(&str, &str) -> bool;
    let compared: [(&str, Keeps); 5] = [
        ("<", |key, bound| key < bound),
        ("<=", |key, bound| key <= bound),
        (">", |key, bound| key > bound),
        (">=", |key, bound| key >= bound),
        ("=", |key, bound| key == bound),
    ];
    let mut book = Notebook::open().await?;
    book.submit(CLAIMS).await?;
    for key in keys {
        book.submit(&format!("(assert (log:0 :l/log {{\"{key}\" m:{key}}}))"))
            .await?;
    }
    for (at, bound) in bounds.into_iter().enumerate() {
        for (by, (sign, keeps)) in compared.iter().enumerate() {
            for (side, comparison) in [
                (0, format!("(?k {sign} \"{bound}\")")),
                (1, format!("(\"{bound}\" {} ?k)", mirrored(sign))),
            ] {
                let name = format!(":q/of-{at}-{by}-{side}*");
                let kept = keys.iter().filter(|key| keeps(key, bound)).count();
                let submitted = book
                    .submit(&format!(
                        "(concept :q/of-{at}-{by}-{side} :the eg.q/of-{at}-{by}-{side} :as {{:k text}})
                         (rule (deduce (?c {name} {{:k ?k}})) (?c :l/log {{?k ?m}}) {comparison})"
                    ))
                    .await;
                // A key given by `=` that no entry can have is refused.
                if submitted.is_err() && sign == &"=" {
                    assert_eq!(kept, 0, "{comparison}");
                    continue;
                }
                submitted.with_context(|| comparison.clone())?;
                let (_, _standing, mut live) =
                    book.counted(&format!("(select (log:0 {name} ?v))"))?;
                book.branch.refresh(&book.operator).await?;
                let answers = live
                    .poll(&book.operator)
                    .await?
                    .map_or(0, |delta| delta.asserted.len());
                assert_eq!(answers, kept, "{comparison}");
            }
        }
    }
    Ok(())
}

/// `sign` with its sides exchanged.
fn mirrored(sign: &str) -> &str {
    match sign {
        "<" => ">",
        "<=" => ">=",
        ">" => "<",
        ">=" => "<=",
        same => same,
    }
}
