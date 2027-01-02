//! Concepts and pages of the todo list in the agreed spelling
//! (`design/relations/haiku/guide.md`, "Queries", "Pages"): a count of
//! what a concept's premises match, a field gathered into a set, a
//! member that may be missing, and a page, a view of a subject whose
//! markup holds a handler. A page is kept as the shape of its
//! value: a select of it answers the fold of its subscription, and its
//! handler, drawn by `dialog-html` and fired, gives back the command it
//! sends.

#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_html::Fired;
use dialog_html::wire::{WireHost, WireOp};
use dialog_notation::compiler::check;
use dialog_notation::view::shape::ShapeError;
use dialog_notation::{Analyzer, Error, Segment};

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
    let analyzer = analyzer()?;
    let checked = dialog_notation::compiler::check_forms(&analyzer, TODO);
    anyhow::ensure!(
        checked.refusals().next().is_none(),
        "{:?}",
        checked.diagnostics()
    );
    Ok(TODO.to_string())
}

/// An analyzer that reads a view's markup under the HTML renderer's
/// policy.
fn analyzer() -> Result<Analyzer> {
    Ok(Analyzer::new()?.with_policies(dialog_html::policies()))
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

/// `{:count (count ?todo)}`: how many todos of a list are still to do,
/// before and after one is completed.
#[dialog_common::test]
async fn it_counts_the_todos_of_a_list_still_to_do() -> Result<()> {
    let mut notebook = todos().await?;
    assert_eq!(
        rows(&mut notebook, "(select (?l :list/remaining ?n))").await?,
        ["(list:home :list/remaining {:count 2})"]
    );
    notebook
        .submit(&format!("(:todo/complete! {{:todo {MILK}}})"))
        .await?;
    assert_eq!(
        rows(&mut notebook, "(select (?l :list/remaining ?n))").await?,
        ["(list:home :list/remaining {:count 1})"]
    );
    notebook
        .submit(&format!("(:todo/complete! {{:todo {PLUMBER}}})"))
        .await?;
    // A list with nothing left to do still has its count.
    assert_eq!(
        rows(&mut notebook, "(select (?l :list/remaining ?n))").await?,
        ["(list:home :list/remaining {:count 0})"]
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
            r#"(concept :todo/tagged :the app.todo/tagged :as {{:tags any :title text}})
               (rule (deduce (?todo :todo/tagged {{:title ?title :tags (distinct ?tags)}}))
                 (?todo :todo/title ?title)
                 (?todo :todo/tag* ?tags))
               (assert ({MILK} :todo/tag* "dairy" :todo/tag* "cold"))"#
        ))
        .await?;
    assert_eq!(
        rows(&mut notebook, "(select (?t :todo/tagged ?c))").await?,
        [
            format!(r#"({MILK} :todo/tagged {{:tags #{{"cold" "dairy"}} :title "Buy milk"}})"#),
            format!(r#"({PLUMBER} :todo/tagged {{:tags #{{}} :title "Call the plumber"}})"#),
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
            r#"(concept :todo/dated :the app.todo/dated :as {{:due (option text) :title text}})
               (rule (deduce (?todo :todo/dated {{:title ?title :due (option ?due)}}))
                 (?todo :todo/title ?title :todo/due (option ?due)))
               (assert ({MILK} :todo/due "monday"))"#
        ))
        .await?;
    assert_eq!(
        rows(&mut notebook, "(select (?t :todo/dated ?c))").await?,
        [
            format!(r#"({MILK} :todo/dated {{:due "monday" :title "Buy milk"}})"#),
            format!(r#"({PLUMBER} :todo/dated {{:title "Call the plumber"}})"#),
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
            r#"(assert ({MILK} :todo/due "monday" :todo/tag* "dairy"))"#
        ))
        .await?;
    assert_eq!(
        rows(&mut notebook, "(select (?t :todo/card ?c))").await?,
        [
            format!(
                r#"({MILK} :todo/card {{:due "monday" :status :todo :tags #{{"dairy"}} :title "Buy milk"}})"#
            ),
            format!(
                r#"({PLUMBER} :todo/card {{:status :todo :tags #{{}} :title "Call the plumber"}})"#
            ),
        ]
    );
    Ok(())
}

/// A read of a concept names the members it wants and the record holds
/// the others: asked by fewer members than its answer has, a concept
/// answers every subject, each with its whole record. A member asked
/// that an answer leaves out, the due date of a todo with none, is not
/// in it.
#[dialog_common::test]
async fn it_answers_a_concept_asked_by_fewer_members_than_its_record_holds() -> Result<()> {
    let mut notebook = todos().await?;
    notebook
        .submit(&format!(r#"(assert ({MILK} :todo/due "monday"))"#))
        .await?;
    assert_eq!(
        rows(&mut notebook, "(select (?t :todo/card {:title ?x}))").await?,
        [
            format!(
                r#"({MILK} :todo/card {{:due "monday" :status :todo :tags #{{}} :title "Buy milk"}})"#
            ),
            format!(
                r#"({PLUMBER} :todo/card {{:status :todo :tags #{{}} :title "Call the plumber"}})"#
            ),
        ]
    );
    assert_eq!(
        rows(&mut notebook, "(select (?t :todo/card {:due (option ?d)}))").await?,
        [
            format!(
                r#"({MILK} :todo/card {{:due "monday" :status :todo :tags #{{}} :title "Buy milk"}})"#
            ),
            format!(
                r#"({PLUMBER} :todo/card {{:status :todo :tags #{{}} :title "Call the plumber"}})"#
            ),
        ]
    );
    assert_eq!(
        rows(
            &mut notebook,
            "(select (?l :list/entry* {:todo ?t :title ?x}))"
        )
        .await?,
        [
            format!(r#"(list:home :list/entry* {{:position "a" :title "Buy milk" :todo {MILK}}})"#),
            format!(
                r#"(list:home :list/entry* {{:position "b" :title "Call the plumber" :todo {PLUMBER}}})"#
            ),
        ]
    );
    // A concept reading another by fewer members.
    notebook
        .submit(
            "(concept :todo/heading :the app.todo/heading :as any) (rule (deduce (?todo :todo/heading ?title))
               (?todo :todo/card {:title ?title}))",
        )
        .await?;
    assert_eq!(
        rows(&mut notebook, "(select (?t :todo/heading ?x))").await?,
        [
            format!(r#"({MILK} :todo/heading "Buy milk")"#),
            format!(r#"({PLUMBER} :todo/heading "Call the plumber")"#),
        ]
    );
    Ok(())
}

/// The page of a todo as a view of it shows it, its status `status`:
/// its title, its status and a button whose click sends
/// `:todo/complete!` for it.
fn todo_page(relation: &str, todo: &str, title: &str, status: &str) -> String {
    format!(
        r#"({todo} :todo/{relation} {{:html [:article [:h1 "{title}"] [:p :{status}] [:button {{:onclick (:todo/complete! {{:todo {todo}}})}} "Done"]]}})"#
    )
}

/// The events the ops bind.
fn bound(ops: &[WireOp]) -> Vec<dialog_html::Binding> {
    ops.iter()
        .filter_map(|op| match op {
            WireOp::Create {
                node: dialog_html::HtmlNode::Element { events, .. },
                ..
            } => Some(events.clone()),
            _ => None,
        })
        .flatten()
        .collect()
}

/// The page `select` asks, drawn by `dialog-html`: it binds one click,
/// and the click fired gives back the command it holds, which is sent.
async fn click(notebook: &mut Notebook, select: &str) -> Result<()> {
    let mut page = notebook.page(select, WireHost::new()).await?;
    notebook.frame(&mut page).await?;
    let events = bound(&page.html.host_mut().take());
    let [event] = events.as_slice() else {
        anyhow::bail!("one event: {events:?}");
    };
    assert_eq!(event.kind, "click");
    let command = page.html.fired(&Fired {
        binding: event.binding,
        data: Vec::new(),
        command: None,
    })?;
    let (_, said) = notebook.submit(&command.text()?).await?;
    assert!(said.is_empty(), "{said:?}");
    Ok(())
}

/// A page a notebook adds: a view of a todo, its markup holding a
/// handler, the send of `:todo/complete!` for the todo shown. A select
/// of it with the todo as its subject answers that todo's page alone,
/// exact; the page drawn, its handler fired and sent completes that
/// todo, and the page asked again shows it done.
#[dialog_common::test]
async fn it_renders_a_page_and_completes_its_todo_through_the_handler() -> Result<()> {
    let mut notebook = todos().await?;
    notebook
        .submit(
            r#"(concept :todo/sheet :the app.todo/sheet :as {:html any})
               (view/html (?todo :todo/sheet ?view)
                 (?todo :todo/title ?title :todo/status ?status)
                 (?view = [:article
                            [:h1 ?title]
                            [:p ?status]
                            [:button {:onclick (:todo/complete! {:todo ?todo})} "Done"]]))"#,
        )
        .await?;
    let select = format!("(select ({MILK} :todo/sheet {{:html ?v}}))");
    assert_eq!(
        rows(&mut notebook, &select).await?,
        [todo_page("sheet", MILK, "Buy milk", "todo")]
    );
    click(&mut notebook, &select).await?;
    assert_eq!(
        rows(&mut notebook, &select).await?,
        [todo_page("sheet", MILK, "Buy milk", "done")]
    );
    assert_eq!(
        rows(&mut notebook, "(select (?l :list/remaining ?n))").await?,
        ["(list:home :list/remaining {:count 1})"]
    );
    Ok(())
}

/// A handler in a page's markup is a send: one of a relation no command
/// declares is refused at the handler as written.
#[dialog_common::test]
fn it_refuses_a_page_handler_of_no_claim() -> Result<()> {
    let page = r#"(concept :todo/sheet :the app.todo/sheet :as {:html any})
                  (view/html (?todo :todo/sheet ?view)
                    (?todo :todo/title ?title)
                    (?view = [:button {:onclick (:todo/finish {:todo ?todo})} ?title]))"#;
    let analyzer = analyzer()?;
    let text = format!("{}\n{page}", accepted()?);
    let checked = check(&analyzer, &text);
    let refused: Vec<_> = checked.refusals().collect();
    let at = dialog_notation::phase::read(&accepted()?)?.len() + 1;
    assert!(
        matches!(refused.as_slice(), [refusal]
            if matches!(&refusal.refusal, Some(Error::Refused(said))
                if said.contains(":onclick posts todo/finish, which is no concept in the channel"))
                && refusal.path == [Segment::Item(at), Segment::Item(2), Segment::Item(1),
                                    Segment::Item(1), Segment::Value(0)]),
        "{refused:?}"
    );
    Ok(())
}

/// The list page as `:list/page` renders `list` named `name` holding
/// `todos`, each `(todo title)`, in that order.
fn list_page(list: &str, name: &str, todos: &[(&str, &str)]) -> String {
    let rows: String = todos
        .iter()
        .map(|(todo, title)| format!(r#" [:li [:a {{:href ["/todos/" {todo}]}} "{title}"]]"#))
        .collect();
    format!(r#"({list} :list/page {{:html [:section [:h1 "{name}"] [:ul{rows}]]}})"#)
}

/// The fixture's `:list/page`, as written: its `... (list [:li …] :by ?position)` spreads
/// the item once for each entry of the list's `:list/item`, the premise
/// only the repeated markup names, in the order of the entries' keys, so
/// by position. A todo put at a position between the others is shown
/// between them, though its title sorts after both; one row per todo.
/// How many are still to do, which the page shows no count of (a view
/// reads no concept's count), is the list's `:list/remaining`.
#[dialog_common::test]
async fn it_asks_the_list_page_its_rows_in_position_order() -> Result<()> {
    let mut notebook = todos().await?;
    assert_eq!(
        rows(&mut notebook, "(select (?l :list/page {:html ?v}))").await?,
        [list_page(
            "list:home",
            "Home",
            &[(MILK, "Buy milk"), (PLUMBER, "Call the plumber")]
        )]
    );
    assert_eq!(
        rows(&mut notebook, "(select (?l :list/remaining ?n))").await?,
        ["(list:home :list/remaining {:count 2})"]
    );
    notebook
        .submit(r#"(:todo/create! {:list list:home :title "Water the plants" :position "aa"})"#)
        .await?;
    let titles = rows(&mut notebook, "(select (?t :todo/title ?x))").await?;
    let plants = titles
        .iter()
        .find(|row| row.contains("Water the plants"))
        .and_then(|row| row.trim_start_matches('(').split_whitespace().next())
        .ok_or_else(|| anyhow::anyhow!("{titles:?}"))?
        .to_string();
    assert_eq!(
        rows(&mut notebook, "(select (?l :list/page {:html ?v}))").await?,
        [list_page(
            "list:home",
            "Home",
            &[
                (MILK, "Buy milk"),
                (&plants, "Water the plants"),
                (PLUMBER, "Call the plumber")
            ]
        )]
    );
    assert_eq!(
        rows(&mut notebook, "(select (?l :list/remaining ?n))").await?,
        ["(list:home :list/remaining {:count 3})"]
    );
    Ok(())
}

/// A repeat with no row is omitted: the list with no todo is shown, its
/// list empty, by the fixture's own `:list/page`, whose
/// `(?list :list/item …)` the repeat alone names. `:list/remaining`,
/// whose rows are the list's items, has no count for it. A repeat that
/// no premise of its own repeats over is refused.
#[dialog_common::test]
async fn it_omits_a_repeat_with_no_row() -> Result<()> {
    let mut notebook = todos().await?;
    notebook
        .submit(r#"(assert (list:work :list/name "Work"))"#)
        .await?;
    assert_eq!(
        rows(&mut notebook, "(select (list:work :list/page {:html ?v}))").await?,
        [list_page("list:work", "Work", &[])]
    );
    assert_eq!(
        rows(&mut notebook, "(select (?l :list/remaining ?n))").await?,
        ["(list:home :list/remaining {:count 2})"]
    );
    let analyzer = analyzer()?;
    let checked = check(
        &analyzer,
        &format!(
            r#"{}
               (concept :list/bare :the app.list/bare :as {{:html any}})
               (view/html (?list :list/bare ?view)
                 (?list :list/name ?name)
                 (?view = [:section [:h1 ?name] [:ul ... (distinct [:li ?title])]]))"#,
            accepted()?
        ),
    );
    let refused: Vec<_> = checked.refusals().collect();
    assert!(
        matches!(refused.as_slice(), [refusal]
            if matches!(&refusal.refusal, Some(Error::Shape(ShapeError::Unread(repeat)))
                if repeat == "... (distinct [:li ?title])")
                && refusal.message.starts_with("... (distinct [:li ?title]) repeats once per row")),
        "{refused:?}"
    );
    Ok(())
}

/// The fixture's `:todo/page`, as written: it reads the todo's title and
/// status. Its markup is exact, its handler the send of `:todo/complete!`
/// for the todo shown; the page drawn, its handler fired and sent
/// completes that todo, and the page asked again shows it done.
#[dialog_common::test]
async fn it_asks_the_todo_page_as_written_and_completes_its_todo() -> Result<()> {
    let mut notebook = todos().await?;
    assert_eq!(
        rows(&mut notebook, "(select (?t :todo/page {:html ?v}))").await?,
        [
            todo_page("page", MILK, "Buy milk", "todo"),
            todo_page("page", PLUMBER, "Call the plumber", "todo"),
        ]
    );
    click(
        &mut notebook,
        &format!("(select ({MILK} :todo/page {{:html ?v}}))"),
    )
    .await?;
    assert_eq!(
        rows(&mut notebook, "(select (?t :todo/page {:html ?v}))").await?,
        [
            todo_page("page", MILK, "Buy milk", "done"),
            todo_page("page", PLUMBER, "Call the plumber", "todo"),
        ]
    );
    Ok(())
}

/// An element that uses an optional variable with no value is left out
/// (`design/relations/haiku/guide.md`, "Pages"): the page of a todo
/// with a due date gives `[:p "Due " …]`, and the page of one with none
/// gives the page without it, read from the stored relation by
/// `(option ?due)` as the guide's own page reads it, and read for a
/// site through its parameter, as the retired `:html/render` query did.
/// That query also read the field from a derived record, `:todo/card`'s
/// `:due (option ?due)`:
/// [`it_reads_an_optional_member_through_the_concept_that_holds_it`].
#[dialog_common::test]
async fn it_leaves_out_an_element_whose_optional_variable_has_no_value() -> Result<()> {
    let mut notebook = todos().await?;
    notebook
        .submit(&format!(
            r#"(assert ({MILK} :todo/due "monday"))
               (concept :todo/due-page :the app.todo/due-page :as {{:html any}})
               (view/html (?todo :todo/due-page ?view)
                 (?todo :todo/title ?title :todo/due (option ?due))
                 (?view = [:article [:h1 ?title] (option [:p "Due " ?due])]))
               (assert (site:1 :site/param {{:todo {MILK}}}))
               (assert (site:2 :site/param {{:todo {PLUMBER}}}))
               (concept :site/due-page :the app.site/due-page :as {{:html any}})
               (view/html (?site :site/due-page ?view)
                 (?site :site/param {{:todo ?todo}})
                 (?todo :todo/title ?title :todo/due (option ?due))
                 (?view = [:article [:h1 ?title] (option [:p "Due " ?due])]))
               (concept :todo/dated :the app.todo/dated :as {{:title text :due (option text)}})
               (assert ({MILK} :todo/dated {{:title "Buy milk" :due "monday"}}))
               (assert ({PLUMBER} :todo/dated {{:title "Call the plumber"}}))
               (concept :site/card-due-page :the app.site/card-due-page :as {{:html any}})
               (view/html (?site :site/card-due-page ?view)
                 (?site :site/param {{:todo ?todo}})
                 (?todo :todo/dated {{:title ?title :due (option ?due)}})
                 (?view = [:article [:h1 ?title] (option [:p "Due " ?due])]))"#
        ))
        .await?;
    assert_eq!(
        rows(
            &mut notebook,
            "(select (?s :site/card-due-page {:html ?v}))"
        )
        .await?,
        [
            r#"(site:1 :site/card-due-page {:html [:article [:h1 "Buy milk"] [:p "Due " "monday"]]})"#,
            r#"(site:2 :site/card-due-page {:html [:article [:h1 "Call the plumber"]]})"#,
        ],
        "read through the concept's record"
    );
    assert_eq!(
        rows(&mut notebook, "(select (?s :site/due-page {:html ?v}))").await?,
        [
            r#"(site:1 :site/due-page {:html [:article [:h1 "Buy milk"] [:p "Due " "monday"]]})"#,
            r#"(site:2 :site/due-page {:html [:article [:h1 "Call the plumber"]]})"#,
        ]
    );
    assert_eq!(
        rows(&mut notebook, "(select (?t :todo/due-page {:html ?v}))").await?,
        [
            format!(
                r#"({MILK} :todo/due-page {{:html [:article [:h1 "Buy milk"] [:p "Due " "monday"]]}})"#
            ),
            format!(r#"({PLUMBER} :todo/due-page {{:html [:article [:h1 "Call the plumber"]]}})"#),
        ]
    );
    Ok(())
}

/// A member a concept's record may leave out, read through that concept
/// as `(option ?due)`, gives each row whether the record holds it or
/// not: a select of the fixture's `:todo/card`, kept as a shape for the
/// set it gathers, a concept and a view reading it, and a view reading it
/// for a site through its parameter each answer both todos, the due date
/// where there is one. Such a select answered no row, and the concept
/// and the views were refused as asking the record by a pattern that is
/// not its shape (R1).
#[dialog_common::test]
async fn it_reads_an_optional_member_through_the_concept_that_holds_it() -> Result<()> {
    let mut notebook = todos().await?;
    notebook
        .submit(&format!(
            r#"(assert ({MILK} :todo/due "monday"))
               (concept :todo/brief :the app.todo/brief :as {{:due (option any) :title any}})
               (rule (deduce (?todo :todo/brief {{:title ?title :due (option ?due)}}))
                 (?todo :todo/card {{:title ?title :due (option ?due)}}))
               (concept :todo/card-page :the app.todo/card-page :as {{:html any}})
               (view/html (?todo :todo/card-page ?view)
                 (?todo :todo/card {{:title ?title :due (option ?due)}})
                 (?view = [:article [:h1 ?title] (option [:p "Due " ?due])]))
               (assert (site:1 :site/param {{:todo {MILK}}}))
               (assert (site:2 :site/param {{:todo {PLUMBER}}}))
               (concept :site/card-page :the app.site/card-page :as {{:html any}})
               (view/html (?site :site/card-page ?view)
                 (?site :site/param {{:todo ?todo}})
                 (?todo :todo/card {{:title ?title :due (option ?due)}})
                 (?view = [:article [:h1 ?title] (option [:p "Due " ?due])]))"#
        ))
        .await?;
    assert_eq!(
        rows(
            &mut notebook,
            "(select (?t :todo/card {:title ?title :due (option ?due)}))"
        )
        .await?,
        [
            format!(
                r#"({MILK} :todo/card {{:due "monday" :status :todo :tags #{{}} :title "Buy milk"}})"#
            ),
            format!(
                r#"({PLUMBER} :todo/card {{:status :todo :tags #{{}} :title "Call the plumber"}})"#
            ),
        ]
    );
    assert_eq!(
        rows(&mut notebook, "(select (?t :todo/brief ?b))").await?,
        [
            format!(r#"({MILK} :todo/brief {{:due "monday" :title "Buy milk"}})"#),
            format!(r#"({PLUMBER} :todo/brief {{:title "Call the plumber"}})"#),
        ]
    );
    assert_eq!(
        rows(&mut notebook, "(select (?t :todo/card-page {:html ?v}))").await?,
        [
            format!(
                r#"({MILK} :todo/card-page {{:html [:article [:h1 "Buy milk"] [:p "Due " "monday"]]}})"#
            ),
            format!(r#"({PLUMBER} :todo/card-page {{:html [:article [:h1 "Call the plumber"]]}})"#),
        ]
    );
    assert_eq!(
        rows(&mut notebook, "(select (?s :site/card-page {:html ?v}))").await?,
        [
            r#"(site:1 :site/card-page {:html [:article [:h1 "Buy milk"] [:p "Due " "monday"]]})"#,
            r#"(site:2 :site/card-page {:html [:article [:h1 "Call the plumber"]]})"#,
        ]
    );
    Ok(())
}

/// What a repeat of the retired query pages was not collected over, a
/// handler in the repeated markup and a repeat inside a repeat, a view
/// lays out: each row's button sends `:todo/complete!` for its own todo,
/// and each todo's row repeats its tags, in their order, none for a
/// todo with none.
#[dialog_common::test]
async fn it_lays_out_a_handler_in_a_repeat_and_a_repeat_inside_another() -> Result<()> {
    let mut notebook = todos().await?;
    notebook
        .submit(&format!(
            r#"(assert ({MILK} :todo/tag* "dairy" :todo/tag* "cold"))
               (concept :list/buttons :the app.list/buttons :as {{:html any}})
               (view/html (?list :list/buttons ?view)
                 (?list :list/name _)
                 (?list :list/item {{?position ?todo}})
                 (?todo :todo/title ?title)
                 (?view = [:ul ... (list [:li [:button {{:onclick (:todo/complete! {{:todo ?todo}})}} ?title]] :by ?position)]))
               (concept :list/nested :the app.list/nested :as {{:html any}})
               (view/html (?list :list/nested ?view)
                 (?list :list/name _)
                 (?list :list/item {{?position ?todo}})
                 (?todo :todo/title ?title)
                 (?todo :todo/tag* ?tag)
                 (?view = [:ul ... (list [:li ?title ... (distinct [:b ?tag])] :by ?position)]))"#
        ))
        .await?;
    assert_eq!(
        rows(&mut notebook, "(select (?l :list/buttons {:html ?v}))").await?,
        [format!(
            r#"(list:home :list/buttons {{:html [:ul [:li [:button {{:onclick (:todo/complete! {{:todo {MILK}}})}} "Buy milk"]] [:li [:button {{:onclick (:todo/complete! {{:todo {PLUMBER}}})}} "Call the plumber"]]]}})"#
        )]
    );
    assert_eq!(
        rows(&mut notebook, "(select (?l :list/nested {:html ?v}))").await?,
        [
            r#"(list:home :list/nested {:html [:ul [:li "Buy milk" [:b "cold"] [:b "dairy"]] [:li "Call the plumber"]]})"#
        ]
    );
    Ok(())
}
