//! Queries of the todo list in the agreed spelling
//! (`design/relations/haiku/guide.md`, "Queries", "Pages"): a count of
//! the rows a query's premises match, a field gathered into a set, a
//! member that may be missing, and a page, its markup bound by
//! `:html/render` with a handler in it. A query has no primitive form:
//! its facts and the handlers of its markup go through the resolve
//! phase, and the query is asked by the analyzer's query machinery.

#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::phase;
use dialog_notation::{Analyzer, Error, Segment, Syntax, check};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// The todo list.
const TODO: &str = include_str!("fixtures/haiku-todo.clj");

/// The milk and the plumber the fixture's two sends make.
const MILK: &str = "id:2nJkdMfiFegmNPemVxGsnG7hZNaWt1vW59Ljf4LsC3sV";
const PLUMBER: &str = "id:FGR5X2jSnCkobRto7DSwK1Xos8cFndG35iR1sLjnSz6R";

/// The todo list as written: the notation accepts every form of it
/// (`tests/relations.rs`).
fn accepted() -> Result<String> {
    let mut analyzer = Analyzer::new()?;
    let checked = dialog_notation::check_forms(&mut analyzer, TODO);
    anyhow::ensure!(
        checked.refusals().next().is_none(),
        "{:?}",
        checked.diagnostics()
    );
    Ok(TODO.to_string())
}

/// A notebook holding the todo list as written and its data: two todos
/// on the home list, each still to do.
async fn todos() -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    let (_, said) = notebook.submit(&accepted()?).await?;
    assert!(said.is_empty(), "{said:?}");
    Ok(notebook)
}

/// The rows `select` answers, in order.
async fn rows(notebook: &mut Notebook, select: &str) -> Result<Vec<String>> {
    let mut found = notebook.submit(select).await?.0;
    found.sort();
    Ok(found)
}

/// `(?count count ?todo)`: how many todos of a list are still to do,
/// folded by Dialog-DB, before and after one is completed.
#[dialog_common::test]
async fn it_counts_the_todos_of_a_list_still_to_do() -> Result<()> {
    let mut notebook = todos().await?;
    assert_eq!(
        rows(&mut notebook, "(select (?l :list/remaining ?n))").await?,
        ["(list/remaining list:home is: 2)"]
    );
    notebook
        .submit(&format!("(:todo/complete {{:todo {MILK}}})"))
        .await?;
    assert_eq!(
        rows(&mut notebook, "(select (?l :list/remaining ?n))").await?,
        ["(list/remaining list:home is: 1)"]
    );
    notebook
        .submit(&format!("(:todo/complete {{:todo {PLUMBER}}})"))
        .await?;
    // A list with nothing left to do still has its count.
    assert_eq!(
        rows(&mut notebook, "(select (?l :list/remaining ?n))").await?,
        ["(list/remaining list:home is: 0)"]
    );
    Ok(())
}

/// `(distinct ?tags)` gathers every tag of a todo into one set, empty
/// for a todo with none.
#[dialog_common::test]
async fn it_gathers_the_tags_of_a_todo_into_a_set() -> Result<()> {
    let mut notebook = todos().await?;
    notebook
        .submit(&format!(
            r#"(query (?todo :todo/tagged {{:title ?title :tags (distinct ?tags)}})
                 (?todo :todo/title ?title :todo/tag* (distinct ?tags)))
               ({MILK} :todo/tag* "dairy" :todo/tag* "cold")"#
        ))
        .await?;
    assert_eq!(
        rows(&mut notebook, "(select (?t :todo/tagged ?c))").await?,
        [
            format!(r#"(todo/tagged {MILK} is: {{:title "Buy milk" :tags #{{"cold" "dairy"}}}})"#),
            format!(r#"(todo/tagged {PLUMBER} is: {{:title "Call the plumber" :tags #{{}}}})"#),
        ]
    );
    Ok(())
}

/// A member that may be missing, read with `(option ?due)`: the record
/// holds it where the todo has a due date and leaves it out where it has
/// none.
#[dialog_common::test]
async fn it_answers_a_record_whose_member_may_be_missing() -> Result<()> {
    let mut notebook = todos().await?;
    notebook
        .submit(&format!(
            r#"(query (?todo :todo/dated {{:title ?title :due (option ?due)}})
                 (?todo :todo/title ?title :todo/due (option ?due)))
               ({MILK} :todo/due "monday")"#
        ))
        .await?;
    assert_eq!(
        rows(&mut notebook, "(select (?t :todo/dated ?c))").await?,
        [
            format!(r#"(todo/dated {MILK} is: {{:title "Buy milk" :due "monday"}})"#),
            format!(r#"(todo/dated {PLUMBER} is: {{:title "Call the plumber"}})"#),
        ]
    );
    Ok(())
}

/// The fixture's `:todo/card`, an optional member beside two required
/// ones and a gathered one: the todo with a due date has it in its
/// record, and the one with none is answered with the member left out.
/// The row is reported as one record that holds the due date as a member
/// that may be missing, which the rule leaves out where it is absent.
#[dialog_common::test]
async fn it_answers_the_card_with_and_without_a_due_date() -> Result<()> {
    let mut notebook = todos().await?;
    notebook
        .submit(&format!(
            r#"({MILK} :todo/due "monday" :todo/tag* "dairy")"#
        ))
        .await?;
    assert_eq!(
        rows(&mut notebook, "(select (?t :todo/card ?c))").await?,
        [
            format!(
                r#"(todo/card {MILK} is: {{:title "Buy milk" :status :todo :due "monday" :tags #{{"dairy"}}}})"#
            ),
            format!(
                r#"(todo/card {PLUMBER} is: {{:title "Call the plumber" :status :todo :tags #{{}}}})"#
            ),
        ]
    );
    Ok(())
}

/// A use of a query names the members it wants and the record holds the
/// others: asked by fewer members than its answer has, a query answers
/// every row, each with the members asked. A member asked that a row
/// leaves out, the due date of a todo with none, has no row.
#[dialog_common::test]
async fn it_answers_a_query_asked_by_fewer_members_than_its_record_holds() -> Result<()> {
    let mut notebook = todos().await?;
    notebook
        .submit(&format!(r#"({MILK} :todo/due "monday")"#))
        .await?;
    assert_eq!(
        rows(&mut notebook, "(select (?t :todo/card {:title ?x}))").await?,
        [
            format!(r#"(todo/card {MILK} is: {{:title "Buy milk"}})"#),
            format!(r#"(todo/card {PLUMBER} is: {{:title "Call the plumber"}})"#),
        ]
    );
    assert_eq!(
        rows(&mut notebook, "(select (?t :todo/card {:due ?d}))").await?,
        [format!(r#"(todo/card {MILK} is: {{:due "monday"}})"#)]
    );
    assert_eq!(
        rows(
            &mut notebook,
            "(select (?l :list/entry {:todo ?t :title ?x}))"
        )
        .await?,
        [
            format!(r#"(list/entry list:home is: {{:todo {MILK} :title "Buy milk"}})"#),
            format!(r#"(list/entry list:home is: {{:todo {PLUMBER} :title "Call the plumber"}})"#),
        ]
    );
    // A query reading another by fewer members.
    notebook
        .submit(
            "(query (?todo :todo/heading ?title)
               (?todo :todo/card {:title ?title}))",
        )
        .await?;
    assert_eq!(
        rows(&mut notebook, "(select (?t :todo/heading ?x))").await?,
        [
            format!(r#"(todo/heading {MILK} is: "Buy milk")"#),
            format!(r#"(todo/heading {PLUMBER} is: "Call the plumber")"#),
        ]
    );
    Ok(())
}

/// A page: a query on the tab's `?site` with a `:route/path`, its todo
/// the capture `:site/param` holds, its markup bound by `:html/render`.
/// The markup is exact, its handler the send of `:todo/complete` for the
/// todo shown; the handler taken from it and sent completes that todo,
/// and the page asked again shows it done. (The fixture's `:todo/page`
/// reads `:todo/card`, which is refused, above; this one reads the title
/// and the status itself.)
#[dialog_common::test]
async fn it_renders_a_page_and_completes_its_todo_through_the_handler() -> Result<()> {
    let mut notebook = todos().await?;
    notebook
        .submit(&format!(
            r#"(query (?site :todo/sheet ?view)
                 :route/path "/sheets/{{todo}}"
                 (?site :site/param {{:todo ?todo}})
                 (?todo :todo/title ?title :todo/status ?status)
                 (?view :html/render
                   [:article
                     [:h1 ?title]
                     [:p ?status]
                     [:button {{:onclick (:todo/complete {{:todo ?todo}})}} "Done"]]))
               (site:1 :site/param {{:todo {MILK}}})"#
        ))
        .await?;
    let page = |status: &str| {
        format!(
            r#"(todo/sheet site:1 is: [:article [:h1 "Buy milk"] [:p :{status}] [:button {{:onclick {{:in :control :claim :many :the :app.todo/complete :of id:HrP6NLCt17JUatwqDKpRhuHNCqrNwJQ1jPBgCzK7L83x :is {{:todo {MILK}}}}}}} "Done"]])"#
        )
    };
    let found = rows(&mut notebook, "(select (?s :todo/sheet ?v))").await?;
    assert_eq!(found, [page("todo")]);

    let parsed = dialog_notation::parse(&found[0])?;
    let [Syntax::Application(_, operand)] = parsed.as_slice() else {
        panic!("{found:?}");
    };
    let markup = operand.terms.get("is").expect("the markup");
    let [handler] = phase::handler::handlers(markup)
        .try_into()
        .expect("one handler");
    let send = phase::handler::send(&handler)?;
    let (_, said) = notebook.submit(&send.form().to_string()).await?;
    assert!(said.is_empty(), "{said:?}");
    assert_eq!(
        rows(&mut notebook, "(select (?s :todo/sheet ?v))").await?,
        [page("done")]
    );
    assert_eq!(
        rows(&mut notebook, "(select (?l :list/remaining ?n))").await?,
        ["(list/remaining list:home is: 1)"]
    );
    Ok(())
}

/// A handler in a page's markup is a send: one of a relation no claim
/// declares is refused at the handler as written.
#[dialog_common::test]
fn it_refuses_a_page_handler_of_no_claim() -> Result<()> {
    let page = r#"(query (?site :todo/sheet ?view)
                    (?site :site/param {:todo ?todo})
                    (?todo :todo/title ?title)
                    (?view :html/render [:button {:onclick (:todo/finish {:todo ?todo})} ?title]))"#;
    let mut analyzer = Analyzer::new()?;
    let text = format!("{}\n{page}", accepted()?);
    let checked = check(&mut analyzer, &text);
    let refused: Vec<_> = checked.refusals().collect();
    let at = phase::read(&accepted()?)?.len();
    assert!(
        matches!(refused.as_slice(), [refusal]
            if matches!(&refusal.refusal, Some(Error::Undeclared(name)) if name == ":todo/finish")
                && refusal.path == [Segment::Item(at), Segment::Item(3), Segment::Item(1),
                                    Segment::Item(1), Segment::Value(0)]),
        "{refused:?}"
    );
    Ok(())
}

/// The list page as `:list/page` renders the home list holding `todos`,
/// each `(todo title)`, in that order, `remaining` still to do.
fn list_page(site: &str, name: &str, remaining: usize, todos: &[(&str, &str)]) -> String {
    let rows: String = todos
        .iter()
        .map(|(todo, title)| format!(r#" [:li [:a {{:href "/todos/{todo}"}} "{title}"]]"#))
        .collect();
    format!(
        r#"(list/page {site} is: [:section [:h1 "{name}"] [:p {remaining} " to do"] [:ul{rows}]])"#
    )
}

/// The fixture's `:list/page`, as written: its `(... [:li …])` repeats
/// the item once for each row of `:list/entry`, the premise only the
/// repeated markup names, in the order `:list/entry` answers them, its
/// record by its members, so by position. A todo put at a position
/// between the others is shown between them, though its title sorts
/// after both; one row per todo.
#[dialog_common::test]
async fn it_asks_the_list_page_its_rows_in_position_order() -> Result<()> {
    let mut notebook = todos().await?;
    notebook
        .submit("(site:1 :site/param {:list list:home})")
        .await?;
    assert_eq!(
        rows(&mut notebook, "(select (?s :list/page ?v))").await?,
        [list_page(
            "site:1",
            "Home",
            2,
            &[(MILK, "Buy milk"), (PLUMBER, "Call the plumber")]
        )]
    );
    notebook
        .submit(r#"(:todo/create {:list list:home :title "Water the plants" :position "aa"})"#)
        .await?;
    let titles = rows(&mut notebook, "(select (?t :todo/title ?x))").await?;
    let plants = titles
        .iter()
        .find(|row| row.contains("Water the plants"))
        .and_then(|row| row.split_whitespace().nth(1))
        .ok_or_else(|| anyhow::anyhow!("{titles:?}"))?
        .to_string();
    assert_eq!(
        rows(&mut notebook, "(select (?s :list/page ?v))").await?,
        [list_page(
            "site:1",
            "Home",
            3,
            &[
                (MILK, "Buy milk"),
                (&plants, "Water the plants"),
                (PLUMBER, "Call the plumber")
            ]
        )]
    );
    Ok(())
}

/// A repeat with no row is omitted: the list with no todo. The fixture's
/// own `:list/page` reads `:list/remaining`, which answers no count for a
/// list with no item (its rows are the list's items, as the fixture
/// writes it), so that page has no answer for it; a page of the same
/// markup that does not read the count shows the list with no `[:li …]`.
#[dialog_common::test]
async fn it_omits_a_repeat_with_no_row() -> Result<()> {
    let mut notebook = todos().await?;
    notebook
        .submit(
            r#"(list:work :list/name "Work")
               (site:2 :site/param {:list list:work})"#,
        )
        .await?;
    assert!(
        rows(&mut notebook, "(select (?s :list/page ?v))")
            .await?
            .is_empty()
    );
    // `(?list :list/entry …)` is named by the repeat alone, so none of
    // its rows is no page: the list is shown, its list empty.
    notebook
        .submit(
            r#"(query (?site :list/rows ?view)
                 (?site :site/param {:list ?list})
                 (?list :list/name ?name)
                 (?list :list/entry {:todo ?todo :title ?title})
                 (?view :html/render [:section [:h1 ?name] [:ul (... [:li ?title])]]))"#,
        )
        .await?;
    assert_eq!(
        rows(&mut notebook, "(select (?s :list/rows ?v))").await?,
        [r#"(list/rows site:2 is: [:section [:h1 "Work"] [:ul]])"#]
    );
    // A repeat that no premise of its own repeats over is refused.
    let mut analyzer = Analyzer::new()?;
    let checked = check(
        &mut analyzer,
        &format!(
            r#"{}
               (query (?site :list/bare ?view)
                 (?site :site/param {{:list ?list}})
                 (?list :list/name ?name)
                 (?view :html/render [:section [:h1 ?name] [:ul (... [:li ?title])]]))"#,
            accepted()?
        ),
    );
    let refused: Vec<_> = checked.refusals().collect();
    assert!(
        matches!(refused.as_slice(), [refusal]
            if matches!(&refusal.refusal, Some(Error::Refused(message))
                if message.starts_with("(... [:li ?title]) repeats once per row"))),
        "{refused:?}"
    );
    Ok(())
}

/// The fixture's `:todo/page`, as written: it reads `:todo/card` by two
/// of its members. Its markup is exact, its handler the send of
/// `:todo/complete` for the todo shown; the handler taken from it and
/// sent completes that todo, and the page asked again shows it done.
#[dialog_common::test]
async fn it_asks_the_todo_page_as_written_and_completes_its_todo() -> Result<()> {
    let mut notebook = todos().await?;
    notebook
        .submit(&format!(r#"(site:1 :site/param {{:todo {MILK}}})"#))
        .await?;
    let page = |status: &str| {
        format!(
            r#"(todo/page site:1 is: [:article [:h1 "Buy milk"] [:p :{status}] [:button {{:onclick {{:in :control :claim :many :the :app.todo/complete :of id:HrP6NLCt17JUatwqDKpRhuHNCqrNwJQ1jPBgCzK7L83x :is {{:todo {MILK}}}}}}} "Done"]])"#
        )
    };
    let found = rows(&mut notebook, "(select (?s :todo/page ?v))").await?;
    assert_eq!(found, [page("todo")]);
    let parsed = dialog_notation::parse(&found[0])?;
    let [Syntax::Application(_, operand)] = parsed.as_slice() else {
        panic!("{found:?}");
    };
    let markup = operand.terms.get("is").expect("the markup");
    let [handler] = phase::handler::handlers(markup)
        .try_into()
        .expect("one handler");
    let (_, said) = notebook
        .submit(&phase::handler::send(&handler)?.form().to_string())
        .await?;
    assert!(said.is_empty(), "{said:?}");
    assert_eq!(
        rows(&mut notebook, "(select (?s :todo/page ?v))").await?,
        [page("done")]
    );
    Ok(())
}

/// An element that uses an optional variable with no value is left out
/// (`design/relations/haiku/guide.md`, "Pages"): the card of a todo with
/// a due date gives `[:p "Due " …]`, and the card of one with none gives
/// the page without it, read from `:todo/card` by `(option ?due)` and
/// from the stored relation as the guide's own page reads it.
#[dialog_common::test]
async fn it_leaves_out_an_element_whose_optional_variable_has_no_value() -> Result<()> {
    let mut notebook = todos().await?;
    notebook
        .submit(&format!(
            r#"({MILK} :todo/due "monday")
               (site:1 :site/param {{:todo {MILK}}})
               (site:2 :site/param {{:todo {PLUMBER}}})
               (query (?site :todo/due-page ?view)
                 (?site :site/param {{:todo ?todo}})
                 (?todo :todo/card {{:title ?title :due (option ?due)}})
                 (?view :html/render [:article [:h1 ?title] [:p "Due " ?due]]))
               (query (?site :todo/stored-due-page ?view)
                 (?site :site/param {{:todo ?todo}})
                 (?todo :todo/title ?title :todo/due (option ?due))
                 (?view :html/render [:article [:h1 ?title] [:p "Due " ?due]]))"#
        ))
        .await?;
    for page in ["todo/due-page", "todo/stored-due-page"] {
        assert_eq!(
            rows(&mut notebook, &format!("(select (?s :{page} ?v))")).await?,
            [
                format!(r#"({page} site:1 is: [:article [:h1 "Buy milk"] [:p "Due " "monday"]])"#),
                format!(r#"({page} site:2 is: [:article [:h1 "Call the plumber"]])"#),
            ]
        );
    }
    Ok(())
}

/// What a repeat is not collected over yet, each refused as
/// `Unsupported` where it is asked: a handler in the repeated markup,
/// whose derivation is a formula among the premises it repeats over,
/// beside the query they read; and a repeat inside a repeat.
#[dialog_common::test]
fn it_refuses_a_repeat_it_cannot_collect_yet() -> Result<()> {
    for (page, said) in [
        (
            r#"(query (?site :list/buttons ?view)
                 (?site :site/param {:list ?list})
                 (?list :list/entry {:todo ?todo :title ?title})
                 (?view :html/render
                   [:ul (... [:li [:button {:onclick (:todo/complete {:todo ?todo})} ?title]])]))"#,
            "beside other premises",
        ),
        (
            r#"(query (?site :list/nested ?view)
                 (?site :site/param {:list ?list})
                 (?list :list/entry {:todo ?todo :title ?title})
                 (?view :html/render [:ul (... [:li (... [:b ?title])])]))"#,
            "a repeat inside another",
        ),
    ] {
        let mut analyzer = Analyzer::new()?;
        let checked = check(&mut analyzer, &format!("{}\n{page}", accepted()?));
        let refused: Vec<_> = checked.refusals().collect();
        assert!(
            matches!(refused.as_slice(), [refusal]
                if matches!(&refusal.refusal, Some(Error::Unsupported(message))
                    if message.contains(said))),
            "{page}: {refused:?}"
        );
    }
    Ok(())
}
