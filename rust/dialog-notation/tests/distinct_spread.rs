//! The rows of a set are spelled `... (distinct ROW)`, and a keyed spread,
//! `... (list ROW :by ?at)`, stands in the order of any value its rows read.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context, Result};
use dialog_html::{HtmlMount, StringHost};
use dialog_notation::compiler::check;
use dialog_notation::live::Live;
use dialog_notation::phase::expand_all;
use dialog_notation::view::leveled::Leveled;
use dialog_notation::view::mount::Mount;
use dialog_notation::view::places::Places;
use dialog_notation::view::shape::{ShapeError, Subscription};
use dialog_notation::{Analyzer, Error, Step};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMED: &str = "
    (concept :t/a :the app.t/a :as text)
    (concept :t/tag :the app.t/tag :as text)
    (concept :t/rank :the app.t/rank :as integer)
    (concept :t/log :the app.t.log :as {text entity})
    (concept :t/n :the app.t/n :as integer)
    (concept :t/view :the app.t/view :as {:html any})";

const FACTS: &str = r#"
    (assert (t:1 :t/a "one")) (assert (t:2 :t/a "two")) (assert (t:3 :t/a "three"))
    (assert (t:1 :t/tag* "pear")) (assert (t:1 :t/tag* "apple")) (assert (t:1 :t/tag* "fig"))
    (assert (t:1 :t/log {"a" t:2})) (assert (t:1 :t/log {"b" t:3}))
    (assert (t:2 :t/rank* 30)) (assert (t:2 :t/rank* 4)) (assert (t:3 :t/rank* 5))"#;

/// A page of `t:1`, kept as facts change.
struct Page {
    subscription: Subscription,
    leveled: Leveled,
    mount: Mount,
    html: HtmlMount<StringHost>,
}

fn steps(view: &str) -> Result<Vec<Step>, Error> {
    let analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = check(
        &analyzer,
        &format!(
            "{CLAIMED} (view/html (?p :t/view ?v) {view}) (select (t:1 :t/view {{:html ?h}}))"
        ),
    );
    match checked.refusals().find_map(|found| found.refusal.clone()) {
        Some(refused) => Err(refused),
        None => Ok(checked.steps().to_vec()),
    }
}

impl Page {
    async fn open(notebook: &Notebook, view: &str) -> Result<Self> {
        let subscription = steps(view)
            .with_context(|| view.to_string())?
            .into_iter()
            .find_map(|step| match step {
                Step::Subscribed(subscription) => Some(*subscription),
                _ => None,
            })
            .context("a subscription")?;
        Self::of(notebook, subscription).await
    }

    async fn of(notebook: &Notebook, subscription: Subscription) -> Result<Self> {
        let leveled = Live::new(notebook.branch.clone()).watch(&subscription)?;
        let places = Places::shaped(&subscription.shaped, &dialog_html::policies())?;
        let mut page = Self {
            mount: Mount::new(leveled.chains().to_vec())?,
            html: HtmlMount::new(StringHost::default(), places)?,
            subscription,
            leveled,
        };
        page.poll(notebook).await?;
        Ok(page)
    }

    async fn poll(&mut self, notebook: &Notebook) -> Result<String> {
        let changes = self.leveled.poll(&notebook.operator).await?;
        self.html.apply(&self.mount.apply(changes)?)?;
        Ok(self.html.host().html())
    }

    /// What it shows after `write`, which is what one opened now shows.
    async fn after(&mut self, notebook: &mut Notebook, write: &str) -> Result<String> {
        notebook.submit(write).await?;
        let live = self.poll(notebook).await?;
        let anew = Self::of(notebook, self.subscription.clone())
            .await?
            .poll(notebook)
            .await?;
        assert_eq!(live, anew, "after {write}");
        Ok(live)
    }
}

async fn notebook() -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMED).await?;
    notebook.submit(FACTS).await?;
    Ok(notebook)
}

/// `... (distinct ROW)` is the set of the rows.
#[dialog_common::test]
async fn it_draws_a_distinct_spread_as_a_set() -> Result<()> {
    let mut notebook = notebook().await?;
    let view = "(?p :t/a _) (?p :t/tag* ?g) (?v = [:ul ... (distinct [:li ?g])])";
    let mut page = Page::open(&notebook, view).await?;
    assert_eq!(
        page.poll(&notebook).await?,
        "<ul><li>apple</li><li>fig</li><li>pear</li></ul>"
    );
    assert_eq!(
        page.after(&mut notebook, r#"(retract (t:1 :t/tag* "fig"))"#)
            .await?,
        "<ul><li>apple</li><li>pear</li></ul>"
    );
    Ok(())
}

/// Two things of one name that both lack what may be missing are one row,
/// however the row marks that, `(option ...)`. The row says no more of one than
/// of the other. One that has it is a row of its own, for as long as it does.
#[dialog_common::test]
async fn it_draws_once_two_rows_that_lack_the_same() -> Result<()> {
    const READS: &str = "(?p :t/a _) (?i :t/a ?a) (?i :t/n (option ?n))";
    // Each row, and what it is for "Eggs" without a number and with 7.
    let cases = [
        (
            "[:li ?a (option [:b ?n])]",
            "<li>Eggs</li>",
            "<li>Eggs<b>7</b></li>",
        ),
        ("[:li ?a (option ?n)]", "<li>Eggs</li>", "<li>Eggs7</li>"),
        (
            "[:li ?a [:b (option ?n)]]",
            "<li>Eggs<b></b></li>",
            "<li>Eggs<b>7</b></li>",
        ),
        (
            r#"[:li {:title (option ["n " ?n])} ?a]"#,
            "<li>Eggs</li>",
            r#"<li title="n 7">Eggs</li>"#,
        ),
    ];
    for (row, without, with) in cases {
        let mut notebook = Notebook::open().await?;
        notebook.submit(CLAIMED).await?;
        notebook
            .submit(r#"(assert (t:1 :t/a "Eggs")) (assert (t:2 :t/a "Eggs"))"#)
            .await?;
        let view = format!("{READS} (?v = [:ul ... (distinct {row})])");
        let mut page = Page::open(&notebook, &view).await?;
        let one = format!("<ul>{without}</ul>");
        assert_eq!(page.poll(&notebook).await?, one, "{row}");
        assert_eq!(
            page.after(&mut notebook, "(assert (t:2 :t/n 7))").await?,
            format!("<ul>{without}{with}</ul>"),
            "{row}"
        );
        assert_eq!(
            page.after(&mut notebook, "(retract (t:2 :t/n 7))").await?,
            one,
            "{row}"
        );
        // The first gets one, then both have the same.
        page.after(&mut notebook, "(assert (t:1 :t/n 7))").await?;
        assert_eq!(
            page.after(&mut notebook, "(assert (t:2 :t/n 7))").await?,
            format!("<ul>{with}</ul>"),
            "{row}"
        );
    }
    Ok(())
}

/// A value that two layers hold, or that two rules conclude, stands once in a
/// page and in a list, and for as long as one of them has it.
#[dialog_common::test]
async fn it_draws_once_what_two_layers_or_two_rules_say() -> Result<()> {
    let mut notebook = notebook().await?;
    notebook
        .submit(
            r#"(concept :t/said :the app.t/said :as text)
            (concept :t/list :the app.t/list :as any)
            (rule (deduce (?p :t/said* ?a)) (?p :t/log {_ ?m}) (?m :t/a ?a))
            (rule (deduce (?p :t/said* ?g)) (?p :t/tag* ?g))
            (rule (deduce (?p :t/list {:x [... (distinct ?s)]})) (?p :t/a _) (?p :t/said* ?s))
            (view/html (?p :t/view [:ul ... (distinct [:li ?s])]) (?p :t/a _) (?p :t/said* ?s))"#,
        )
        .await?;
    let mut page = notebook
        .page("(select (t:1 :t/view {:html ?h}))", StringHost::default())
        .await?;
    for (write, said) in [
        // The tag is in two layers.
        (
            r#"(assert (t:1 :t/tag* "fig" :in :session))"#,
            &["apple", "fig", "pear", "three", "two"][..],
        ),
        // The rule over the log says "fig" too.
        (
            r#"(assert (t:2 :t/a "fig"))"#,
            &["apple", "fig", "pear", "three"],
        ),
        (
            r#"(retract (t:1 :t/tag* "fig" :in :session))"#,
            &["apple", "fig", "pear", "three"],
        ),
        (
            r#"(retract (t:1 :t/tag* "fig"))"#,
            &["apple", "fig", "pear", "three"],
        ),
        (
            r#"(assert (t:2 :t/a "two"))"#,
            &["apple", "pear", "three", "two"],
        ),
    ] {
        notebook.submit(write).await?;
        notebook.frame(&mut page).await?;
        let rows: String = said.iter().map(|said| format!("<li>{said}</li>")).collect();
        assert_eq!(
            page.html.host().html(),
            format!("<ul>{rows}</ul>"),
            "{write}"
        );
        let (answer, _) = notebook.submit("(select (t:1 :t/list {:x ?x}))").await?;
        let listed: Vec<String> = said.iter().map(|said| format!("{said:?}")).collect();
        let listed = listed.join(" ");
        assert_eq!(
            answer,
            [format!("(t:1 :t/list {{:x [{listed}]}})")],
            "{write}"
        );
    }
    Ok(())
}

/// A row that has no `?n` leaves out the element that shows it, wherever the
/// list stands: the whole of the view, inside an element, inside two, and in
/// the row of another list. So with a list in the order of `?n`.
#[dialog_common::test]
async fn it_leaves_out_what_shows_a_missing_value_wherever_the_list_stands() -> Result<()> {
    let list = "[:ul ... (distinct [:li ?s (option [:b ?n])])]";
    let ordered = "[:ul ... (list [:li ?s (option [:b ?n])] :by ?n)]";
    for (view, before, after) in [
        (list.to_string(), "", ""),
        (format!("[:div {list}]"), "<div>", "</div>"),
        (
            format!("[:div [:p [:i ?a] {list}]]"),
            "<div><p><i>one</i>",
            "</p></div>",
        ),
        (
            format!("[:ol ... (distinct [:li ?a {list}])]"),
            "<ol><li>one",
            "</li></ol>",
        ),
        (format!("[:div {ordered}]"), "<div>", "</div>"),
        (
            format!("[:ol ... (distinct [:li ?a {ordered}])]"),
            "<ol><li>one",
            "</li></ol>",
        ),
    ] {
        let mut notebook = notebook().await?;
        let body = "(?p :t/a _) (?p :t/a ?a) (?p :t/log {_ ?m}) (?m :t/a ?s) (?m :t/n (option ?n))";
        let mut page = Page::open(&notebook, &format!("{body} (?v = {view})")).await?;
        let shows = |rows: &str| format!("{before}<ul>{rows}</ul>{after}");
        // A set stands in the order of what its rows show, a keyed list where
        // no row has a key in the order of the things.
        let keyed = view.contains(":by ?n");
        assert_eq!(
            page.poll(&notebook).await?,
            shows(match keyed {
                true => "<li>two</li><li>three</li>",
                false => "<li>three</li><li>two</li>",
            }),
            "{view}"
        );
        for (write, rows) in [
            (
                "(assert (t:3 :t/n 5))",
                match keyed {
                    true => "<li>two</li><li>three<b>5</b></li>",
                    false => "<li>three<b>5</b></li><li>two</li>",
                },
            ),
            (
                "(assert (t:2 :t/n 7))",
                match keyed {
                    true => "<li>three<b>5</b></li><li>two<b>7</b></li>",
                    false => "<li>three<b>5</b></li><li>two<b>7</b></li>",
                },
            ),
            (
                "(retract (t:3 :t/n 5))",
                match keyed {
                    true => "<li>three</li><li>two<b>7</b></li>",
                    false => "<li>three</li><li>two<b>7</b></li>",
                },
            ),
        ] {
            assert_eq!(
                page.after(&mut notebook, write).await?,
                shows(rows),
                "{view} after {write}"
            );
        }
    }
    Ok(())
}

/// Rows marked for a value the page lacks are left out, and their list stands
/// empty, inside an element as where the list is the whole of the view.
#[dialog_common::test]
async fn it_empties_a_list_whose_rows_show_what_the_page_lacks() -> Result<()> {
    for (view, before, after) in [
        ("[:ul ... (distinct (option [:li ?g ?n]))]", "", ""),
        (
            "[:div [:ul ... (distinct (option [:li ?g ?n]))]]",
            "<div>",
            "</div>",
        ),
    ] {
        let mut notebook = notebook().await?;
        let body = "(?p :t/a _) (?p :t/tag* ?g) (?p :t/n (option ?n))";
        let mut page = Page::open(&notebook, &format!("{body} (?v = {view})")).await?;
        assert_eq!(
            page.poll(&notebook).await?,
            format!("{before}<ul></ul>{after}")
        );
        let rows = "<li>apple1</li><li>fig1</li><li>pear1</li>";
        assert_eq!(
            page.after(&mut notebook, "(assert (t:1 :t/n 1))").await?,
            format!("{before}<ul>{rows}</ul>{after}")
        );
    }
    Ok(())
}

/// A row that is marked is left out where its value is, and the list
/// around it stands, wherever that is.
#[dialog_common::test]
async fn it_leaves_out_a_row_of_a_missing_value_and_not_its_list() -> Result<()> {
    let mut notebook = notebook().await?;
    let body = "(?p :t/a ?a) (?p :t/log {_ ?m}) (?m :t/a ?s) (?m :t/n (option ?n))";
    let view = format!("{body} (?v = [:div [:ul ... (distinct (option [:li ?s ?n]))]])");
    let mut page = Page::open(&notebook, &view).await?;
    assert_eq!(page.poll(&notebook).await?, "<div><ul></ul></div>");
    assert_eq!(
        page.after(&mut notebook, "(assert (t:3 :t/n 5))").await?,
        "<div><ul><li>three5</li></ul></div>"
    );
    assert_eq!(
        page.after(&mut notebook, "(retract (t:3 :t/n 5))").await?,
        "<div><ul></ul></div>"
    );
    Ok(())
}

/// `... #{ROW}`, the older spelling, is no spread of rows: it is refused, and
/// what is written of a set of rows says `distinct`.
#[dialog_common::test]
fn it_refuses_a_set_after_the_dots() -> Result<()> {
    for row in ["[:li ?g]", "{:tag ?g :of ?p}", "?g"] {
        for around in [
            "[:ul SPREAD]",
            "[:main [:ul ... (list [:li SPREAD] :by ?k)]]",
        ] {
            let set = around.replace("SPREAD", &format!("... #{{{row}}}"));
            let view = format!("(?p :t/a _) (?p :t/log* {{?k _}}) (?p :t/tag* ?g) (?v = {set})");
            let refused = steps(&view).err();
            assert!(
                matches!(&refused, Some(Error::Shape(ShapeError::Malformed(said)))
                    if said.contains("#{")),
                "{set}: {refused:?}"
            );
        }
        let spelled = format!("... (distinct {row})");
        let view = format!(
            "(view/html (?p :t/view ?v) (?p :t/a _) (?p :t/tag* ?g) (?v = [:ul {spelled}]))"
        );
        let read = dialog_notation::parse(&view)?.remove(0);
        let core = expand_all(&read).map_err(|(_, error)| error)?;
        let written = core[0].form().to_string();
        assert!(written.contains(&spelled), "{written}");
        let again = dialog_notation::parse(&written)?.remove(0);
        let again = again.form().to_string();
        assert!(again.contains(&spelled), "{again}");
    }
    Ok(())
}

/// Rows stand in the order of the value a keyed spread names: one each
/// where the row holds several, a number as a number, and a row moves when
/// its value is another.
#[dialog_common::test]
async fn it_orders_rows_by_a_value_they_read() -> Result<()> {
    let mut notebook = notebook().await?;
    let tags = "(?p :t/a _) (?p :t/tag* ?g) (?v = [:ul ... (list [:li ?g] :by ?g)])";
    let mut page = Page::open(&notebook, tags).await?;
    assert_eq!(
        page.after(&mut notebook, r#"(assert (t:1 :t/tag* "banana"))"#)
            .await?,
        "<ul><li>apple</li><li>banana</li><li>fig</li><li>pear</li></ul>"
    );
    // By a value of what an entry holds, and not by the entry's key.
    let ranks = "(?p :t/a _) (?p :t/log {?k ?m}) (?m :t/rank* ?r) (?m :t/a ?a)
        (?v = [:ul ... (list [:li ?a] :by ?r)])";
    let mut page = Page::open(&notebook, ranks).await?;
    assert_eq!(
        page.poll(&notebook).await?,
        "<ul><li>two</li><li>three</li><li>two</li></ul>"
    );
    assert_eq!(
        page.after(&mut notebook, "(retract (t:2 :t/rank* 4))")
            .await?,
        "<ul><li>three</li><li>two</li></ul>"
    );
    let names = "(?p :t/a _) (?p :t/log {?k ?m}) (?m :t/a ?a)
        (?v = [:ul ... (list [:li {:key ?k} ?a] :by ?a)])";
    let mut page = Page::open(&notebook, names).await?;
    assert_eq!(
        page.poll(&notebook).await?,
        r#"<ul><li key="b">three</li><li key="a">two</li></ul>"#
    );
    assert_eq!(
        page.after(&mut notebook, r#"(assert (t:2 :t/a "first"))"#)
            .await?,
        r#"<ul><li key="a">first</li><li key="b">three</li></ul>"#
    );
    // Two collections lead to the rows, and neither orders them.
    let deep = "(?p :t/a _) (?p :t/log {?k ?q}) (?q :t/log {?j ?m}) (?m :t/a ?a)
        (?v = [:ul ... (list [:li ?a] :by ?a)])";
    let mut page = Page::open(&notebook, deep).await?;
    assert_eq!(
        page.after(
            &mut notebook,
            r#"(assert (t:2 :t/log {"y" t:1})) (assert (t:3 :t/log {"x" t:3}))"#
        )
        .await?,
        "<ul><li>one</li><li>three</li></ul>"
    );
    Ok(())
}

/// A row that may lack the value stands first where it does, and moves when
/// it gets one. It is the element that shows the value that is left out.
#[dialog_common::test]
async fn it_puts_a_row_that_lacks_its_value_first() -> Result<()> {
    let mut notebook = notebook().await?;
    let names = "(?p :t/a _) (?p :t/log {?k ?m}) (?m :t/a (option ?a))
        (?v = [:ul ... (list [:li {:key ?k} (option [:b ?a])] :by ?a)])";
    let mut page = Page::open(&notebook, names).await?;
    let named = r#"<li key="b"><b>three</b></li><li key="a"><b>two</b></li>"#;
    assert_eq!(
        page.after(&mut notebook, r#"(assert (t:1 :t/log {"c" t:4}))"#)
            .await?,
        format!(r#"<ul><li key="c"></li>{named}</ul>"#)
    );
    assert_eq!(
        page.after(&mut notebook, r#"(assert (t:4 :t/a "zero"))"#)
            .await?,
        format!(r#"<ul>{named}<li key="c"><b>zero</b></li></ul>"#)
    );
    Ok(())
}

/// An entity, a value of the page and a name that no premise gives a value
/// order nothing, and `distinct` takes one row.
#[dialog_common::test]
fn it_refuses_a_spread_that_says_no_rows_or_no_order() {
    for key in ["m", "a", "zz", "y"] {
        let refused = steps(&format!(
            "(?p :t/a _) (?p :t/a ?a) (?p :t/log {{?k ?m}}) (unless (?m :t/a ?y)) (?v = [:ul ... (list [:li {{:of ?m}}] :by ?{key})])"
        ));
        assert!(
            matches!(&refused, Err(Error::Shape(ShapeError::Unkeyed(_, given))) if given == key),
            "{key}: {refused:?}"
        );
    }
    let refused =
        steps("(?p :t/a _) (?p :t/tag* ?g) (?v = [:ul ... (distinct [:li ?g] [:li ?g])])");
    assert!(
        matches!(&refused, Err(Error::Shape(ShapeError::Malformed(_)))),
        "{refused:?}"
    );
}

/// A fold where a row stands, inside one, or in a member that gathers no such
/// fold, is refused with what to write in its place. It was shown as the text
/// that is written, `(count "pear")`.
#[dialog_common::test]
fn it_refuses_a_fold_nothing_works_out() -> Result<()> {
    let refused = |text: &str| -> Result<Option<Error>> {
        let analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
        let checked = check(&analyzer, &format!("{CLAIMED} {text}"));
        Ok(checked.refusals().find_map(|found| found.refusal.clone()))
    };
    let read = "(?p :t/a _) (?p :t/rank* ?g) (?p :t/log* {?k _})";
    let rule = |value: &str| {
        format!(
            "(concept :t/rows :the app.t/rows :as any) (rule (deduce (?p :t/rows {value})) {read})"
        )
    };
    let view = |markup: &str| format!("(view/html (?p :t/view {markup}) {read})");
    for (word, fold, advised) in [
        ("count", "(count ?g)", true),
        ("min", "(min ?g)", true),
        ("max", "(max ?g)", true),
        ("distinct", "(distinct ?g)", true),
        ("sum", "(sum ?g)", false),
        ("avg", "(avg ?g)", false),
    ] {
        // The rule the error says to write is accepted, and is not said of a
        // fold that no rule takes.
        let alone = refused(&format!(
            "(concept :my/{word} :the app.my/{word} :as any) (rule (deduce (?p :my/{word} {fold})) {read})"
        ))?;
        assert_eq!(alone.is_none(), advised, "{fold}: {alone:?}");
        for rows in [
            format!("... (distinct {fold})"),
            format!("... (list {fold} :by ?k)"),
            format!("... (distinct [?g {fold} [{fold}]])"),
        ] {
            // A part of a row gathers a count and a set, as a member does.
            let gathers = rows.contains("[?g") && ["count", "distinct"].contains(&word);
            for text in [
                rule(&format!("{{:r [{rows}]}}")),
                rule(&format!("{{:in {{:r [{rows}]}}}}")),
            ] {
                let refused = refused(&text)?;
                let folded = matches!(&refused, Some(Error::Shape(ShapeError::Folded { fold: said, concluded, .. }))
                    if said == fold && *concluded == advised);
                assert_eq!(folded, !gathers, "{text}: {refused:?}");
            }
            for text in [
                view(&format!("[:ul {rows}]")),
                view(&format!("[:main [:ul {rows}]]")),
            ] {
                let refused = refused(&text)?.with_context(|| text.clone())?;
                // A condition takes a count, and the variable it names is
                // shown: said of no fold that nothing takes.
                let named = !rows.contains("[?g") && ["count", "min", "max"].contains(&word);
                let said = match named {
                    true => format!("`(?all = {fold})`, and show `?all`"),
                    false => " in a template: ".into(),
                };
                assert!(refused.to_string().contains(&said), "{refused}");
            }
        }
    }
    // A field has its own error, and a member inside a row takes no more.
    let field = refused(&rule("{:n (sum ?g)}"))?;
    assert!(matches!(field, Some(Error::Unfolded(_))), "{field:?}");
    let member = refused(&rule("{:r [... (distinct {:n (max ?g)})]}"))?;
    assert!(
        matches!(member, Some(Error::Shape(ShapeError::Folded { .. }))),
        "{member:?}"
    );
    // What is gathered, and a form that is quoted, are no such fold.
    for text in [
        rule("{:n (count ?g) :all (distinct ?g)}"),
        rule("{:r [... (distinct [?g '(count ?g)])] :n (count ?g)}"),
        rule("{:r [... (distinct `(count ?g))]}"),
    ] {
        assert_eq!(refused(&text)?, None, "{text}");
    }
    Ok(())
}
