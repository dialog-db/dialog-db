//! What a page shows of a value that may be missing, `?note` of `(?i
//! :item/note (option ?note))`: each place its markup can hold one, with
//! the value there, missing, and coming and going while the page is open,
//! on the page of the program that wrote the view and of one that read it
//! from the branch; and what is refused where nothing says what to leave
//! out (#2309).

use std::collections::{BTreeMap, BTreeSet};

use anyhow::{Context, Result, bail};
use dialog_html::wire::{WireHost, WireOp};
use dialog_html::{Binding, Fired, HtmlMount, HtmlNode, Refused, StringHost};
use dialog_notation::apply::Writer;
use dialog_notation::live::Live;
use dialog_notation::view::followed::{Followed, Shown};
use dialog_notation::view::mount::Mount;
use dialog_notation::view::shape::ShapeError;
use dialog_notation::{Analyzer, Checked, Error, answer, apply, check_on};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_repository::Branch;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const CLAIMS: &str = r#"
(concept :list/name :the app.list/name :as text)
(concept :list/item :the app.list/item :as entity)
(concept :item/name :the app.item/name :as text)
(concept :item/note :the app.item/note :as (option text))
(concept :item/unit :the app.item/unit :as (option text))
(concept :item/tag :the app.item/tag :as text)
(concept :item/line :the app.item/line :as {:html any})
(concept :item/set :the app.item/set :as {:item entity :note (option text)})
(concept :item/need :the app.item/need :as {:item entity :note text})
"#;

/// Milk has a note and a unit, and eggs have neither.
const FACTS: &str = r#"
(assert (l:1 :list/name "Groceries" :list/item* i:1 :list/item* i:2))
(assert (i:1 :item/name "Milk" :item/note "oat" :item/unit "cup" :item/tag* "a"))
(assert (i:2 :item/name "Eggs" :item/tag* "b"))
"#;

/// The premises that read an item of a list and its note.
const READ: &str = "(?l :list/name _) (?l :list/item* ?i) (?i :item/name ?name) \
                    (?i :item/note (option ?note))";

/// The list view `at`, a row of `markup` for each item `premises` reads.
fn listed(at: usize, markup: &str, premises: &str) -> String {
    format!(
        "(concept :list/view-{at} :the app.list/view-{at} :as {{:html any}})\n\
         (view/html (?l :list/view-{at} [:ul ... (distinct {markup})])\n  {premises})"
    )
}

/// A program over a branch, which knows what its own documents say.
struct Program<'a, E> {
    branch: &'a Branch,
    analyzer: Analyzer,
    env: &'a E,
}

impl<'a, E: Writer> Program<'a, E> {
    async fn open(branch: &'a Branch, env: &'a E) -> Result<Self> {
        let mut program = Program {
            branch,
            analyzer: Analyzer::new()?.with_policies(dialog_html::policies()),
            env,
        };
        program.write(CLAIMS).await?;
        Ok(program)
    }

    async fn check(&self, text: &str) -> Result<Checked> {
        Ok(check_on(&self.analyzer, self.branch, text, self.env).await?)
    }

    async fn write(&mut self, text: &str) -> Result<()> {
        let checked = self.check(text).await?;
        if let Some(refused) = checked.refusals().next() {
            bail!("{text}: {}", refused.message);
        }
        apply(&mut self.analyzer, self.branch, &checked, self.env).await?;
        Ok(())
    }

    /// Why `text` is refused, or `None` where it is not.
    async fn refused(&self, text: &str) -> Result<Option<Error>> {
        let checked = self.check(text).await?;
        let mut refusals = checked.refusals();
        refusals
            .next()
            .map(|said| said.refusal.clone().context(said.message.clone()))
            .transpose()
    }

    /// What `text`, a select, answers.
    async fn ask(&self, text: &str) -> Result<Vec<String>> {
        let checked = self.check(text).await?;
        let mut rows = Vec::new();
        for form in answer(self.branch, &checked, self.env).await.forms {
            rows.extend(form.answered?.iter().map(ToString::to_string));
        }
        Ok(rows)
    }
}

/// An open page of one view, drawn as text and as operations on nodes.
struct Page {
    followed: Followed,
    mount: Option<Mount>,
    text: Option<HtmlMount<StringHost>>,
    wire: Option<HtmlMount<WireHost>>,
    /// The nodes of the rows' own elements, `li`.
    rows: BTreeSet<u32>,
    /// What each node binds.
    bound: BTreeMap<u32, Vec<Binding>>,
}

impl Page {
    async fn open<E: Writer>(program: &Program<'_, E>, at: usize) -> Result<Page> {
        let text = format!("(select (l:1 :list/view-{at} {{:html ?page}}))");
        let live = Live::from(program.branch);
        let mut page = Page {
            followed: live.follow(&program.analyzer, &text, program.env).await?,
            mount: None,
            text: None,
            wire: None,
            rows: BTreeSet::new(),
            bound: BTreeMap::new(),
        };
        page.poll(program.env).await?;
        Ok(page)
    }

    /// Take in what changed. The row elements made and taken away since.
    async fn poll<E: Writer>(&mut self, env: &E) -> Result<usize> {
        let edits = match self.followed.poll(env).await? {
            Shown::Unchanged => return Ok(0),
            Shown::Rows(rows) => bail!("the view is not drawn: {rows:?}"),
            Shown::Drawn { places, frame } => {
                let mount = self.mount.insert(Mount::new(places.chains().to_vec())?);
                self.text = Some(HtmlMount::new(StringHost::default(), (*places).clone())?);
                self.wire = Some(HtmlMount::new(WireHost::new(), *places)?);
                mount.apply(frame)?
            }
            Shown::Changed(frame) => self.mount.as_mut().context("a page")?.apply(frame)?,
        };
        self.text.as_mut().context("a page")?.apply(&edits)?;
        let wire = self.wire.as_mut().context("a page")?;
        wire.apply(&edits)?;
        let mut moved = 0;
        for op in wire.host_mut().take() {
            match op {
                WireOp::Create {
                    id,
                    node: HtmlNode::Element { tag, events, .. },
                    ..
                } => {
                    if tag == "li" {
                        self.rows.insert(id);
                        moved += 1;
                    }
                    self.bound.insert(id, events);
                }
                WireOp::Set {
                    id,
                    node: HtmlNode::Element { events, .. },
                } => {
                    self.bound.insert(id, events);
                }
                WireOp::Remove { dropped, .. } => {
                    for id in dropped {
                        moved += usize::from(self.rows.remove(&id));
                        self.bound.remove(&id);
                    }
                }
                _ => {}
            }
        }
        Ok(moved)
    }

    fn html(&self) -> String {
        let text = self.text.as_ref();
        text.map_or(String::new(), |html| html.host().html())
    }

    /// What the page gets of the event `binding`.
    fn fired(&self, binding: u32) -> Result<String, Refused> {
        let wire = self.wire.as_ref().expect("a page that is drawn");
        let data = Vec::new();
        let command = wire.fired(&Fired {
            binding,
            data,
            command: None,
        })?;
        Ok(command.text().expect("a command that can be written"))
    }

    fn bindings(&self) -> Vec<u32> {
        let bound = self.bound.values().flatten();
        bound.map(|event| event.binding).collect()
    }

    /// The commands every event bound on the page builds.
    fn commands(&self) -> Result<BTreeSet<String>, Refused> {
        self.bindings()
            .into_iter()
            .map(|binding| self.fired(binding))
            .collect()
    }
}

/// Whether `html` is a list of the two `rows`, which stand in the order of
/// what each shows.
fn drawn_as(html: &str, [one, other]: [&str; 2]) -> bool {
    let list = |rows: [&str; 2]| format!("<ul>{}</ul>", rows.concat());
    html == list([one, other]) || html == list([other, one])
}

/// Each view of `cases`, a row's markup, its premises, and the rows it draws
/// where eggs have the note `rye` and where they have none, drawn by the
/// program that wrote it and by one that did not, over a note asserted, taken
/// back and asserted again. Only the row that shows something else is made
/// anew, a page opened afresh shows the same, and the fact its rule concludes
/// holds the same markup for both programs.
async fn drawn(cases: &[(&str, String, [&str; 2], &str)]) -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let mut author = Program::open(&branch, &env).await?;
    author.write(FACTS).await?;
    for (at, (markup, premises, ..)) in cases.iter().enumerate() {
        author.write(&listed(at, markup, premises)).await?;
    }
    let mut reader = Program::open(&branch, &env).await?;
    for at in 0..cases.len() {
        let claim = format!("(concept :list/view-{at} :the app.list/view-{at} :as {{:html any}})");
        reader.write(&claim).await?;
    }
    let mut pages = Vec::new();
    for at in 0..cases.len() {
        for program in [&author, &reader] {
            pages.push((at, Page::open(program, at).await?));
        }
    }
    for (step, there) in [
        ("", false),
        (r#"(assert (i:2 :item/note "rye"))"#, true),
        (r#"(retract (i:2 :item/note "rye"))"#, false),
        (r#"(assert (i:2 :item/note "rye"))"#, true),
    ] {
        if !step.is_empty() {
            author.write(step).await?;
        }
        for (at, page) in &mut pages {
            let (markup, _, [milk, with], without) = &cases[*at];
            let moved = page.poll(&env).await?;
            let eggs = if there { with } else { without };
            let html = page.html();
            assert!(
                drawn_as(&html, [milk, eggs]),
                "{markup} after {step:?}: {html}"
            );
            // A row that is left out, or is back, is the one row that is.
            // One comes or goes, or one goes and another comes in its place.
            let few = match (step, *without) {
                ("", _) => 0,
                (_, "") => 1,
                _ => 2,
            };
            assert!(moved <= few, "{markup}: the other row stays, {step:?}");
        }
        for (at, (markup, _, [milk, with], without)) in cases.iter().enumerate() {
            let fresh = Page::open(&reader, at).await?;
            let eggs = if there { with } else { without };
            let html = fresh.html();
            assert!(
                drawn_as(&html, [milk, eggs]),
                "{markup} opened afresh: {html}"
            );
            for (_, page) in pages.iter().filter(|(of, _)| *of == at) {
                assert_eq!(page.html(), html, "{markup} after {step:?}");
            }
            let asked = format!("(select (l:1 :list/view-{at} {{:html ?page}}))");
            let told = author.ask(&asked).await?;
            assert_eq!(told.len(), 1, "{markup}: {told:?}");
            assert_eq!(told, reader.ask(&asked).await?, "{markup} after {step:?}");
        }
    }
    Ok(())
}

/// An element, text, an attribute and an attribute of several parts that are
/// marked are left out where the note is missing and are there where it is
/// not, and an element whose text alone is marked stays.
#[dialog_common::test]
async fn it_leaves_out_what_is_marked_and_nothing_else() -> Result<()> {
    let read = || READ.to_string();
    drawn(&[
        (
            "[:li ?name (option [:b ?note])]",
            read(),
            ["<li>Milk<b>oat</b></li>", "<li>Eggs<b>rye</b></li>"],
            "<li>Eggs</li>",
        ),
        (
            "[:li ?name [:b (option ?note)]]",
            read(),
            ["<li>Milk<b>oat</b></li>", "<li>Eggs<b>rye</b></li>"],
            "<li>Eggs<b></b></li>",
        ),
        (
            "[:li ?name (option ?note) \"!\"]",
            read(),
            ["<li>Milkoat!</li>", "<li>Eggsrye!</li>"],
            "<li>Eggs!</li>",
        ),
        (
            "[:li {:title (option ?note)} ?name]",
            read(),
            [
                r#"<li title="oat">Milk</li>"#,
                r#"<li title="rye">Eggs</li>"#,
            ],
            "<li>Eggs</li>",
        ),
        (
            r#"[:li {:title (option ["with " ?note])} ?name]"#,
            read(),
            [
                r#"<li title="with oat">Milk</li>"#,
                r#"<li title="with rye">Eggs</li>"#,
            ],
            "<li>Eggs</li>",
        ),
    ])
    .await
}

/// A mark is about the plain variables in it, all of them, and one further in
/// about its own part alone. A row of several notes has the element for each
/// of them, and a view placed in another leaves out what it marks and keeps
/// its row.
#[dialog_common::test]
async fn it_reads_marks_in_marks_and_in_a_view_placed_in_another() -> Result<()> {
    let unit = || format!("{READ} (?i :item/unit (option ?unit))");
    drawn(&[
        (
            "[:li ?name (option [:b ?note (option [:i ?unit])])]",
            unit(),
            [
                "<li>Milk<b>oat<i>cup</i></b></li>",
                "<li>Eggs<b>rye</b></li>",
            ],
            "<li>Eggs</li>",
        ),
        (
            "[:li ?name (option [:b ?note ?unit]) (option ?note)]",
            unit(),
            ["<li>Milk<b>oatcup</b>oat</li>", "<li>Eggsrye</li>"],
            "<li>Eggs</li>",
        ),
        (
            "[:li ?name (option [:b ?note])]",
            READ.replace(":item/note", ":item/note*"),
            ["<li>Milk<b>oat</b></li>", "<li>Eggs<b>rye</b></li>"],
            "<li>Eggs</li>",
        ),
        (
            "?row",
            "(?l :list/name _) (?l :list/item* ?i) (?i :item/line {:html ?row}))\n\
             (view/html (?i :item/line [:li {:title (option ?note)} ?name (option [:b ?note])])\n  \
             (?i :item/name ?name) (?i :item/note (option ?note))"
                .to_string(),
            [
                r#"<li title="oat">Milk<b>oat</b></li>"#,
                r#"<li title="rye">Eggs<b>rye</b></li>"#,
            ],
            "<li>Eggs</li>",
        ),
    ])
    .await
}

/// What one mark needs leaves out nothing around it that is not marked,
/// whatever order the conditions stand in: an element that holds a marked value
/// beside a mark that needs that value and another, as text, an attribute, a
/// handler and a list in it. A mark around a constant leaves nothing out.
#[dialog_common::test]
async fn it_keeps_an_element_around_marks_in_every_order_of_the_conditions() -> Result<()> {
    let read = "(?l :list/name _) (?l :list/item* ?i) (?i :item/name ?name)";
    let [note, unit] = [
        "(?i :item/note (option ?note))",
        "(?i :item/unit (option ?unit))",
    ];
    let mut cases = Vec::new();
    for premises in [
        format!("{read} {note} {unit}"),
        format!("{unit} {read} {note}"),
        format!("{unit} {note} {read}"),
    ] {
        cases.extend([
            (
                "[:li ?name [:u (option ?note) (option [:i ?note ?unit])]]",
                premises.clone(),
                [
                    "<li>Milk<u>oat<i>oatcup</i></u></li>",
                    "<li>Eggs<u>rye</u></li>",
                ],
                "<li>Eggs<u></u></li>",
            ),
            (
                r#"[:li ?name [:u {:title (option ["t " ?note])} "x" (option [:i ?unit ?note])]]"#,
                premises.clone(),
                [
                    r#"<li>Milk<u title="t oat">x<i>cupoat</i></u></li>"#,
                    r#"<li>Eggs<u title="t rye">x</u></li>"#,
                ],
                "<li>Eggs<u>x</u></li>",
            ),
            (
                "[:li ?name [:u {:onclick (option (:item/need! {:item ?i :note ?note}))} \
                 (option [:i ?note ?unit])]]",
                premises.clone(),
                ["<li>Milk<u><i>oatcup</i></u></li>", "<li>Eggs<u></u></li>"],
                "<li>Eggs<u></u></li>",
            ),
            (
                "[:li ?name [:u (option [:b ?note ?unit]) \
                 [:q ... (distinct [:em ?tag (option ?note)])]]]",
                format!("{premises} (?i :item/tag* ?tag)"),
                [
                    "<li>Milk<u><b>oatcup</b><q><em>aoat</em></q></u></li>",
                    "<li>Eggs<u><q><em>brye</em></q></u></li>",
                ],
                "<li>Eggs<u><q><em>b</em></q></u></li>",
            ),
            (
                "[:li {:title (option \"x\")} (option [:i ?name (option [:b ?note ?unit])]) \
                 (option ?note)]",
                premises,
                [
                    r#"<li title="x"><i>Milk<b>oatcup</b></i>oat</li>"#,
                    r#"<li title="x"><i>Eggs</i>rye</li>"#,
                ],
                r#"<li title="x"><i>Eggs</i></li>"#,
            ),
        ]);
    }
    drawn(&cases).await?;

    // The select says a constant as it is.
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let mut author = Program::open(&branch, &env).await?;
    author.write(FACTS).await?;
    let markup = r#"[:li {:title (option "x") :class (option ["a" "b"])} ?name]"#;
    author.write(&listed(0, markup, READ)).await?;
    let told = author
        .ask("(select (l:1 :list/view-0 {:html ?page}))")
        .await?;
    assert_eq!(told.len(), 1);
    assert!(!told[0].contains("option"), "{told:?}");
    Ok(())
}

/// A row that is marked is left out whole, and its list stays: a mark further
/// in is about its own part there too. A row that is not left out keeps its
/// element.
#[dialog_common::test]
async fn it_leaves_out_a_row_that_is_marked() -> Result<()> {
    let unit = format!("{READ} (?i :item/unit (option ?unit))");
    drawn(&[
        (
            "(option [:li ?name ?note])",
            READ.to_string(),
            ["<li>Milkoat</li>", "<li>Eggsrye</li>"],
            "",
        ),
        (
            "(option [:li ?name [:b ?note] (option [:i ?unit])])",
            unit.clone(),
            [
                "<li>Milk<b>oat</b><i>cup</i></li>",
                "<li>Eggs<b>rye</b></li>",
            ],
            "",
        ),
        (
            "(option [:li {:title (option ?unit)} ?name [:b ?note]])",
            unit,
            [
                r#"<li title="cup">Milk<b>oat</b></li>"#,
                "<li>Eggs<b>rye</b></li>",
            ],
            "",
        ),
    ])
    .await
}

/// A field marked in what a handler sends is left out of the command, and a
/// handler that is marked is not there: nothing is bound for eggs, and an
/// event bound while they had a note is stale once it is taken back. What a
/// marked send stands beside, `:prevent-default`, stays, and posts nothing.
#[dialog_common::test]
async fn it_sends_without_a_marked_field_and_binds_no_marked_handler() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let mut author = Program::open(&branch, &env).await?;
    author.write(FACTS).await?;
    let views = [
        "[:li {:onclick (:item/set! {:item ?i :note (option ?note)})} ?name]",
        "[:li {:onclick (option (:item/need! {:item ?i :note ?note}))} ?name]",
        "[:li {:onclick {:assert (option (:item/need! {:item ?i :note ?note})) \
         :prevent-default true}} ?name]",
    ];
    for (at, markup) in views.iter().enumerate() {
        author.write(&listed(at, markup, READ)).await?;
    }
    let mut reader = Program::open(&branch, &env).await?;
    for at in 0..views.len() {
        let claim = format!("(concept :list/view-{at} :the app.list/view-{at} :as {{:html any}})");
        reader.write(&claim).await?;
    }
    let set = |i: u8, note: &str| format!("(:item/set! {{:item i:{i} :note \"{note}\"}})");
    let need = |i: u8, note: &str| format!("(:item/need! {{:item i:{i} :note \"{note}\"}})");
    let assert = r#"(assert (i:2 :item/note "rye"))"#;
    let retract = r#"(retract (i:2 :item/note "rye"))"#;

    for program in [&author, &reader] {
        let mut sent = Page::open(program, 0).await?;
        let mut bound = Page::open(program, 1).await?;
        let mut held = Page::open(program, 2).await?;
        let mut writer = Program::open(&branch, &env).await?;
        let without = BTreeSet::from([set(1, "oat"), "(:item/set! {:item i:2})".to_string()]);
        assert_eq!(sent.commands()?, without);
        assert_eq!(bound.commands()?, BTreeSet::from([need(1, "oat")]));
        let silent = |page: &Page| {
            let fired = page
                .bindings()
                .into_iter()
                .map(|binding| page.fired(binding));
            let (posted, silent): (Vec<_>, Vec<_>) = fired.partition(Result::is_ok);
            assert!(
                silent
                    .iter()
                    .all(|refused| matches!(refused, Err(Refused::Silent(_)))),
                "{silent:?}"
            );
            (posted.len(), silent.len())
        };
        assert_eq!(silent(&held), (1, 1));

        writer.write(assert).await?;
        for (page, few) in [(&mut sent, 0), (&mut bound, 2), (&mut held, 2)] {
            assert_eq!(page.poll(&env).await?, few, "what sends its item stays");
        }
        assert_eq!(
            sent.commands()?,
            BTreeSet::from([set(1, "oat"), set(2, "rye")])
        );
        let needed = BTreeSet::from([need(1, "oat"), need(2, "rye")]);
        assert_eq!(bound.commands()?, needed);
        assert_eq!(silent(&held), (2, 0));
        let eggs = bound
            .bindings()
            .into_iter()
            .find(|binding| bound.fired(*binding).as_ref() == Ok(&need(2, "rye")))
            .context("a handler of the eggs' row")?;

        writer.write(retract).await?;
        for (page, few) in [(&mut sent, 0), (&mut bound, 2), (&mut held, 2)] {
            assert_eq!(page.poll(&env).await?, few, "what sends its item stays");
        }
        assert_eq!(sent.commands()?, without);
        assert_eq!(bound.commands()?, BTreeSet::from([need(1, "oat")]));
        assert_eq!(silent(&held), (1, 1));
        assert_eq!(bound.fired(eggs), Err(Refused::Stale(eggs)));
    }
    Ok(())
}

/// A row that shows its item is the item's, and stays the same element as
/// what may be missing of it comes and goes.
#[dialog_common::test]
async fn it_keeps_the_element_of_a_row_that_shows_its_item() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let mut author = Program::open(&branch, &env).await?;
    author.write(FACTS).await?;
    for (at, markup) in [
        "[:li {:id ?i} ?name (option [:b ?note])]",
        "[:li {:id ?i :title (option [\"of \" ?note])} ?name]",
        "[:li {:id ?i} ?name [:b (option ?note)]]",
    ]
    .into_iter()
    .enumerate()
    {
        author.write(&listed(at, markup, READ)).await?;
        let mut page = Page::open(&author, at).await?;
        let without = page.html();
        author.write(r#"(assert (i:2 :item/note "rye"))"#).await?;
        assert_eq!(page.poll(&env).await?, 0, "{markup}");
        assert!(page.html().contains("rye"), "{markup}: {}", page.html());
        author.write(r#"(retract (i:2 :item/note "rye"))"#).await?;
        assert_eq!(page.poll(&env).await?, 0, "{markup}");
        assert_eq!(page.html(), without, "{markup}");
    }
    Ok(())
}

/// A value that may be missing and stands plainly in markup is refused, by
/// its name and with what to write, and each thing it says to write is
/// accepted.
#[dialog_common::test]
async fn it_refuses_what_may_be_missing_shown_plainly() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let program = Program::open(&branch, &env).await?;
    // What is refused, the part to replace, and the part marked around it.
    for (markup, plain, marked) in [
        (
            "[:li ?name [:b ?note]]",
            "[:b ?note]",
            Some("(option [:b ?note])"),
        ),
        (
            "[:li ?name ?note]",
            "[:li ?name ?note]",
            Some("(option [:li ?name ?note])"),
        ),
        (
            "[:li {:title ?note} ?name]",
            "[:li {:title ?note} ?name]",
            Some("(option [:li {:title ?note} ?name])"),
        ),
        (
            r#"[:li {:title ["with " ?note]} ?name]"#,
            r#"["with " ?note]"#,
            Some(r#"(option ["with " ?note])"#),
        ),
        (
            "[:li {:onclick (:item/set! {:item ?i :note ?note})} ?name]",
            "(:item/set! {:item ?i :note ?note})",
            Some("(option (:item/set! {:item ?i :note ?note}))"),
        ),
    ] {
        let refused = program.refused(&listed(0, markup, READ)).await?;
        let Some(Error::Shape(ShapeError::Unmarked { variable, around })) = &refused else {
            bail!("{markup}: {refused:?}");
        };
        assert_eq!((variable.as_str(), around.as_deref()), ("note", marked));
        assert!(
            refused
                .as_ref()
                .is_some_and(|said| said.to_string().contains("(option ?note)"))
        );
        let alone = markup.replace("?note", "(option ?note)");
        let around = marked.map(|marked| markup.replace(plain, marked));
        for instead in [Some(alone), around].into_iter().flatten() {
            let refused = program.refused(&listed(0, &instead, READ)).await?;
            assert!(refused.is_none(), "{instead}: {refused:?}");
        }
        // What another premise reads plainly is in every row there is.
        let there = format!("{READ} (text ?note)");
        let refused = program.refused(&listed(0, markup, &there)).await?;
        assert!(refused.is_none(), "{markup}: {refused:?}");
    }
    Ok(())
}

/// A page's own element stands in nothing it could be left out of, a row of
/// what may be missing alone is told by nothing, and a field a command requires
/// is given a value.
#[dialog_common::test]
async fn it_refuses_a_mark_that_leaves_nothing_to_draw() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let program = Program::open(&branch, &env).await?;
    let page = "(view/html (?i :item/line (option [:p ?name ?note]))\n  \
                (?i :item/name ?name) (?i :item/note (option ?note)))";
    let refused = program.refused(page).await?;
    assert!(
        matches!(&refused, Some(Error::Shape(ShapeError::Outermost(marked)))
            if marked == "(option [:p ?name ?note])"),
        "{refused:?}"
    );
    for markup in ["[:li (option ?note)]", "[:li (option [:b ?note])]"] {
        let premises = "(?l :list/name _) (?l :list/item* ?i) (?i :item/note (option ?note))";
        let refused = program.refused(&listed(0, markup, premises)).await?;
        assert!(
            matches!(&refused, Some(Error::Shape(ShapeError::Nameless { shown, .. }))
                if shown == "?note"),
            "{markup}: {refused:?}"
        );
    }
    let markup = "[:li {:onclick (:item/need! {:item ?i :note (option ?note)})} ?name]";
    let refused = program.refused(&listed(0, markup, READ)).await?;
    assert!(
        matches!(&refused, Some(Error::Unfilled(_, command, field, variable))
            if command == "item/need!" && field == "note" && variable == "note"),
        "{refused:?}"
    );
    Ok(())
}

/// A handler that is marked says nothing of what another sends: the item, the
/// subject of every condition, is there for both.
#[dialog_common::test]
async fn it_takes_a_marked_handler_beside_one_that_is_not() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let program = Program::open(&branch, &env).await?;
    for shared in [
        "[:i {:onclick (option (:item/need! {:item ?i :note ?note}))} \"share\"]",
        "(option [:i {:onclick (:item/need! {:item ?i :note ?note})} \"share\"])",
    ] {
        let markup = format!(
            "[:li ?name [:b {{:onclick (:item/set! {{:item ?i :note (option ?note)}})}} \"clear\"] {shared}]"
        );
        let refused = program.refused(&listed(0, &markup, READ)).await?;
        assert!(refused.is_none(), "{markup}: {refused:?}");
    }
    Ok(())
}
