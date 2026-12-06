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
const MILK: &str = "id:6wM1W765zQtP761uUVFkYJ9LUwGxkSkdz5niADDBMDto";
const PLUMBER: &str = "id:5NBEV6aFEcJ799inUENnAfP3e9NiXKNcJSN4tgEycjB7";

/// The forms of the todo list the notation accepts, as one document: all
/// but the page that repeats markup (`tests/relations.rs`).
fn accepted() -> Result<String> {
    let parsed = dialog_notation::parse_document(TODO);
    let mut analyzer = Analyzer::new()?;
    let checked = dialog_notation::check_forms(&mut analyzer, TODO);
    let lines: Vec<&str> = TODO.lines().collect();
    let mut kept = String::new();
    for (at, _) in parsed.trees.iter().enumerate() {
        if checked
            .refusals()
            .any(|diagnostic| diagnostic.path.first() == Some(&Segment::Item(at)))
        {
            continue;
        }
        let span = parsed
            .written
            .span(&[Segment::Item(at)])
            .ok_or_else(|| anyhow::anyhow!("a place for form {at}"))?;
        kept.push_str(&lines[span.start.line as usize..=span.end.line as usize].join("\n"));
        kept.push('\n');
    }
    Ok(kept)
}

/// A notebook holding the todo list and its data: two todos on the home
/// list, each still to do.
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
                 (?todo :todo/title ?title :todo/tag (distinct ?tags)))
               ({MILK} :todo/tag "dairy" :todo/tag "cold")"#
        ))
        .await?;
    assert_eq!(
        rows(&mut notebook, "(select (?t :todo/tagged ?c))").await?,
        [
            format!(r#"(todo/tagged {PLUMBER} is: {{:title "Call the plumber" :tags #{{}}}})"#),
            format!(r#"(todo/tagged {MILK} is: {{:title "Buy milk" :tags #{{"cold" "dairy"}}}})"#),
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
            format!(r#"(todo/dated {PLUMBER} is: {{:title "Call the plumber"}})"#),
            format!(r#"(todo/dated {MILK} is: {{:title "Buy milk" :due "monday"}})"#),
        ]
    );
    Ok(())
}

/// The fixture's `:todo/card`, an optional member beside two required
/// ones, is accepted, and asking it is refused by Dialog-DB: the rule
/// the query machinery derives for a query of several columns reports
/// `?due` as a field the conclusion requires
/// (`rust/dialog-query/src/rule/analyzer.rs:603`). So is the fixture's
/// `:todo/page`, which reads it.
#[dialog_common::test]
fn it_refuses_asking_the_card_whose_due_date_may_be_missing() -> Result<()> {
    for asked in [
        "(select (?t :todo/card {:title ?x}))",
        "(select (?s :todo/page ?v))",
    ] {
        let mut analyzer = Analyzer::new()?;
        let checked = check(&mut analyzer, &format!("{}\n{asked}", accepted()?));
        let refused: Vec<_> = checked.refusals().collect();
        assert!(
            matches!(refused.as_slice(), [refusal]
                if matches!(&refusal.refusal, Some(Error::Refused(message))
                    if message.contains("is optional but the conclusion requires a value"))),
            "{asked}: {refused:?}"
        );
    }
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
            r#"(todo/sheet site:1 is: [:article [:h1 "Buy milk"] [:p :{status}] [:button {{:onclick {{:in :control :claim :many :the :app.todo/complete :of id:HhLQFeX1Rgu277uzhYHu3n9rxQhM9xSJtYCgnUa62N8d :is {{:todo {MILK}}}}}}} "Done"]])"#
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
                                    Segment::Item(1), Segment::Value(0), Segment::Operator]),
        "{refused:?}"
    );
    Ok(())
}
