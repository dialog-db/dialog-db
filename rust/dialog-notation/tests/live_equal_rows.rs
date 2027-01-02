//! A live view, count and select say what one drawn or asked anew says,
//! where a read answers one row more than once: an entity that a keyed
//! collection holds under several keys, read without its key (#1458).

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

#[path = "support/row.rs"]
mod row;

use anyhow::Result;
use dialog_html::{HtmlMount, StringHost};
use dialog_notation::compiler::check;
use dialog_notation::live::{Live, Standing};
use dialog_notation::view::leveled::Leveled;
use dialog_notation::view::mount::Mount;
use dialog_notation::view::places::Places;
use dialog_notation::view::shape::Subscription;
use dialog_notation::{Analyzer, Step};
use std::collections::BTreeMap;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMED: &str = "
    (concept :z/title :the app.z/title :as text)
    (concept :z/log :the app.z.log :as {text entity})
    (concept :z/n :the app.z/n :as integer)
    (concept :z/measure :the app.z/measure :as any)
    (concept :z/on :the app.z/on :as entity)
    (concept :z/entries :the app.z/entries :as natural)
    (concept :z/view :the app.z/view :as {:html any})
    (rule (deduce (?p :z/entries (count ?m))) (?p :z/log {_ _}) (?p :z/log {?k ?m}))
    (concept :z/top :the app.z/top :as {:n any})
    (rule (deduce (?p :z/top {:n (max ?n)})) (?p :z/title _) (?p :z/log {?k ?m}) (?m :z/n ?n))";

/// Views of a page that read its log without the key.
const VIEWS: [&str; 8] = [
    // The entries, and their count.
    "(?p :z/title _) (?p :z/log {?k ?m})
     (?v = [:main [:p (count ?m)] [:ul ... (distinct [:li {:of ?m}])]])",
    // The entries alone.
    "(?p :z/title _) (?p :z/log {?k ?m}) (?v = [:ul ... (distinct [:li {:of ?m}])])",
    // What each entry says.
    "(?p :z/title _) (?p :z/log {?k ?m}) (?m :z/n ?n)
     (?v = [:ul ... (distinct [:li ?n])])",
    // A list in each row of a list.
    "(?p :z/title _) (?p :z/log {?k ?m}) (?m :z/log {?j ?o})
     (?v = [:ul ... (distinct [:li {:of ?m} ... (distinct [:b {:of ?o}])])])",
    // The keys, counted.
    "(?p :z/title _) (?p :z/log {?k ?m}) (?v = [:p (count ?k)])",
    // The keys counted, beside the entities counted and listed.
    "(?p :z/title _) (?p :z/log {?k ?m}) (?p :z/log {?j ?o}) (?p :z/log {?i ?q})
     (?v = [:main [:p (count ?k)] [:b (count ?o)] [:ul ... (distinct [:li {:of ?q}])]])",
    // The key shown.
    "(?p :z/title _) (?p :z/log {?k ?m}) (?v = [:ul ... (list [:li {:of ?m}] :by ?k)])",
    // The key shown, in a set.
    "(?p :z/title _) (?p :z/log {?k ?m}) (?v = [:ul ... (distinct [:li {:of ?m} ?k])])",
];

/// Selects of the same read: its rows, and folds of them.
const SELECTS: [&str; 5] = [
    "(query (deduce (my:row :my/row* {:p ?p :m ?m})) (?p :z/on ?m) (?p :z/log {?k ?m}))",
    "(?p :z/entries ?n)",
    "(?p :z/top {:n ?n})",
    "(query (deduce (my:row :my/row* {:p ?p :n ?n})) (?p :z/n ?n) (?p :z/log {?k ?m}) (?m :z/n ?n))",
    // Two numbers read as one integer are two equal rows (#1388).
    "(?p :z/measure* (integer ?n))",
];

fn subscription_of(view: &str) -> Result<Subscription> {
    let analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = check(
        &analyzer,
        &format!("{CLAIMED} (view/html (?p :z/view ?v) {view}) (page:1 :z/view {{:html ?h}})"),
    );
    let refused: Vec<String> = checked
        .refusals()
        .map(|diagnostic| diagnostic.message.clone())
        .collect();
    anyhow::ensure!(refused.is_empty(), "{view}: {refused:?}");
    checked
        .steps()
        .iter()
        .find_map(|step| match step {
            Step::Subscribed(subscription) => Some((**subscription).clone()),
            _ => None,
        })
        .ok_or_else(|| anyhow::anyhow!("no select of a view"))
}

/// A view kept drawn on a branch.
struct Drawn {
    watched: Leveled,
    mount: Mount,
    html: HtmlMount<StringHost>,
}

impl Drawn {
    fn of(notebook: &Notebook, subscription: &Subscription) -> Result<Self> {
        let watched = Live::new(notebook.branch.clone()).watch(subscription)?;
        Ok(Self {
            mount: Mount::new(watched.chains().to_vec())?,
            html: HtmlMount::new(
                StringHost::default(),
                Places::shaped(&subscription.shaped, &dialog_html::policies())?,
            )?,
            watched,
        })
    }

    async fn draw(&mut self, notebook: &Notebook) -> Result<String> {
        let frame = self.watched.poll(&notebook.operator).await?;
        self.html.apply(&self.mount.apply(frame)?)?;
        Ok(self.html.host().html())
    }
}

/// A select kept standing, and the answers it last gave.
struct Stood {
    text: &'static str,
    standing: Standing,
    answers: Vec<String>,
}

impl Stood {
    fn of(notebook: &mut Notebook, text: &'static str) -> Result<Self> {
        let query = notebook.select(text)?;
        Ok(Self {
            text,
            standing: Live::new(notebook.branch.clone()).standing(&query)?,
            answers: Vec::new(),
        })
    }

    async fn answers(&mut self, notebook: &Notebook) -> Result<Vec<String>> {
        if let Some(answers) = self.standing.poll(&notebook.operator).await? {
            self.answers = answers.iter().map(row::value).collect();
            self.answers.sort();
        }
        Ok(self.answers.clone())
    }
}

/// Every view and select kept over one notebook.
struct Page {
    notebook: Notebook,
    views: Vec<(Subscription, Drawn)>,
    selects: Vec<Stood>,
}

impl Page {
    async fn open(facts: &str) -> Result<Self> {
        let mut notebook = Notebook::open().await?;
        write(&mut notebook, CLAIMED).await?;
        write(&mut notebook, facts).await?;
        let mut views = Vec::new();
        for view in VIEWS {
            let subscription = subscription_of(view)?;
            views.push((subscription.clone(), Drawn::of(&notebook, &subscription)?));
        }
        let mut selects = Vec::new();
        for text in SELECTS {
            selects.push(Stood::of(&mut notebook, text)?);
        }
        let mut page = Self {
            notebook,
            views,
            selects,
        };
        page.agrees("as it is opened").await?;
        Ok(page)
    }

    /// Compare each with one drawn or asked anew.
    async fn agrees(&mut self, after: &str) -> Result<()> {
        for (at, (subscription, drawn)) in self.views.iter_mut().enumerate() {
            let live = drawn.draw(&self.notebook).await?;
            let anew = Drawn::of(&self.notebook, subscription)?
                .draw(&self.notebook)
                .await?;
            assert_eq!(live, anew, "{} after {after}", VIEWS[at]);
        }
        for stood in &mut self.selects {
            let live = stood.answers(&self.notebook).await?;
            let mut anew = Stood::of(&mut self.notebook, stood.text)?;
            let anew = anew.answers(&self.notebook).await?;
            assert_eq!(live, anew, "{} after {after}", stood.text);
            let asked = self.notebook.submit(stood.text).await?.0;
            assert_eq!(live, asked, "{} asked after {after}", stood.text);
        }
        Ok(())
    }

    async fn write(&mut self, text: &str) -> Result<()> {
        write(&mut self.notebook, text).await?;
        self.agrees(text).await
    }
}

async fn write(notebook: &mut Notebook, text: &str) -> Result<()> {
    let (_, diagnostics) = notebook.submit(text).await?;
    anyhow::ensure!(diagnostics.is_empty(), "{text}: {diagnostics:?}");
    Ok(())
}

/// The page, two entries that say numbers, and a list of an entry's own.
const FACTS: &str = r#"
    (assert (page:1 :z/title "one")) (assert (e:4 :z/n 4)) (assert (e:5 :z/n 5))
    (assert (page:1 :z/log {"a" e:4})) (assert (page:1 :z/log {"c" e:4}))
    (assert (e:4 :z/log {"x" e:5})) (assert (e:4 :z/log {"y" e:5}))"#;

/// An entry stands under two keys as the page is opened, and goes from one
/// and then from the other: nothing of it stays.
#[dialog_common::test]
async fn it_drops_a_row_reached_in_two_ways_when_the_last_is_gone() -> Result<()> {
    for keys in [["a", "c"], ["c", "a"]] {
        let mut page = Page::open(FACTS).await?;
        for key in keys {
            page.write(&format!(r#"(retract (page:1 :z/log {{"{key}" e:4}}))"#))
                .await?;
        }
        let shown = page.views[1].1.html.host().html();
        assert!(!shown.contains("e:4"), "{shown}");
        assert!(page.selects[0].answers.is_empty());
        for key in ["x", "y"] {
            page.write(&format!(r#"(retract (e:4 :z/log {{"{key}" e:5}}))"#))
                .await?;
        }
    }
    Ok(())
}

/// One key is given another entry, and then the other: as a retraction.
#[dialog_common::test]
async fn it_drops_a_row_reached_in_two_ways_when_another_takes_its_places() -> Result<()> {
    let mut page = Page::open(FACTS).await?;
    page.write(r#"(assert (page:1 :z/log {"a" e:5}))"#).await?;
    page.write(r#"(assert (page:1 :z/log {"c" e:5}))"#).await?;
    page.write(r#"(assert (e:5 :z/n 4))"#).await?;
    Ok(())
}

/// Two numbers of one entity that read as one integer answer a select
/// twice, until #1388 is decided: a live select gives as many as one asked
/// anew when one goes, and none when both have.
#[dialog_common::test]
async fn it_drops_an_equal_row_of_a_select_when_its_number_is_gone() -> Result<()> {
    for order in [["1.25", "1.5"], ["1.5", "1.25"]] {
        let mut page =
            Page::open("(assert (page:1 :z/measure* 1.25)) (assert (page:1 :z/measure* 1.5))")
                .await?;
        for number in order {
            page.write(&format!("(retract (page:1 :z/measure* {number}))"))
                .await?;
        }
        assert!(page.selects[4].answers.is_empty());
    }
    Ok(())
}

/// Entries put, replaced and taken out at random, several in one commit and
/// some in the session.
#[dialog_common::test]
async fn it_agrees_with_a_read_anew_over_random_writes() -> Result<()> {
    for seed in 1..=4u64 {
        let mut state = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
        let mut below = |n: usize| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state >> 11) as usize % n
        };
        let mut page = Page::open(FACTS).await?;
        for _ in 0..30 {
            // One entry a place: two forms of one document that say different
            // values of it are refused.
            let mut document = BTreeMap::new();
            for _ in 0..1 + below(2) {
                let of = ["page:1", "page:1", "e:4", "e:5"][below(4)];
                let how = ["assert", "assert", "retract"][below(3)];
                let layer = ["", "", " :in :session"][below(3)];
                let (place, value, end) = match below(5) {
                    0 => (format!("e:{} :z/n", 4 + below(3)), "", ""),
                    _ => {
                        let key = ["a", "b", "c"][below(3)];
                        (format!(r#"{of} :z/log {{"{key}""#), "e:", "}")
                    }
                };
                let form = format!("({how} ({place} {value}{}{end}{layer}))", 4 + below(3));
                document.insert(place, form);
            }
            let document = document.into_values().collect::<Vec<_>>().join(" ");
            page.write(&document).await?;
        }
    }
    Ok(())
}
