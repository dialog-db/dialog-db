//! A count, a set, a greatest or a least of what a name with no star gives is
//! of one value at most, so its author all but certainly forgot the star: it is
//! refused, with the star put in.

#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context, Result};
use dialog_notation::compiler::check;
use dialog_notation::view::shape::ShapeError;
use dialog_notation::{Analyzer, Error};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = r#"
(concept :post/title :the app.post/title :as text)
(concept :post/tag :the app.post/tag :as text)
(concept :post/tags :the app.post/tags :as natural)
(concept :post/all :the app.post/all :as any)
(concept :post/most :the app.post/most :as text)
(concept :post/page :the app.post/page :as any)
(concept :todo/owner :the app.todo/owner :as entity)
(concept :person/team :the app.person/team :as entity)
(concept :item/shop :the app.item/shop :as entity)
(concept :item/at :the app.item/at :as natural)
(concept :shop/newest :the app.shop/newest :as any)
"#;

/// A post with two tags, and one with none.
const DATA: &str = r#"
(assert (p:1 :post/title "A")) (assert (p:2 :post/title "B"))
(assert (p:1 :post/tag* "x")) (assert (p:1 :post/tag* "y"))
(assert (t:1 :todo/owner o:1)) (assert (t:2 :todo/owner o:2))
(assert (o:1 :person/team team:1)) (assert (o:2 :person/team team:1))
(assert (i:1 :item/shop s:1 :item/at 1)) (assert (i:2 :item/shop s:1 :item/at 2))
"#;

const COUNTS: &str =
    "(rule (deduce (?p :post/tags (count ?t))) (?p :post/title _) (?p :post/tag ?t))";

const WARNING: &str =
    "(concept :rule/warning :the dialog.rule/warning :as text) (?r :rule/warning* ?why)";

fn refusal(text: &str) -> Result<Option<Error>> {
    let analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let text = format!("{CLAIMS}{text}");
    let checked = check(&analyzer, &text);
    let refused = checked.refusals().next();
    Ok(refused.and_then(|refused| refused.refusal.clone()))
}

async fn notebook() -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    notebook.submit(DATA).await?;
    Ok(notebook)
}

/// Each is refused with the word, what it gathers and the line to write.
#[dialog_common::test]
async fn it_refuses_a_gather_of_one() -> Result<()> {
    for (text, word, of, line) in [
        (COUNTS, "count", "?t", "(?p :post/tag* ?t)"),
        (
            "(rule (deduce (?p :post/all (distinct ?t))) (?p :post/title _) (?p :post/tag ?t))",
            "distinct",
            "?t",
            "(?p :post/tag* ?t)",
        ),
        (
            "(rule (deduce (?p :post/most (max ?t))) (?p :post/tag ?t))",
            "max",
            "?t",
            "(?p :post/tag* ?t)",
        ),
        (
            "(rule (deduce (?p :post/most (min ?t))) (?p :post/tag ?t))",
            "min",
            "?t",
            "(?p :post/tag* ?t)",
        ),
        (
            "(query (deduce (my:row :my/row* [?p (count ?t)])) (?p :post/title _) (?p :post/tag ?t))",
            "count",
            "?t",
            "(?p :post/tag* ?t)",
        ),
        (
            "(query (deduce (my:row :my/row* {:p ?p :most (max ?t)})) (?p :post/tag ?t))",
            "max",
            "?t",
            "(?p :post/tag* ?t)",
        ),
        (
            "(?p :post/tag (count ?t))",
            "count",
            "?t",
            "(?p :post/tag* (count ?t))",
        ),
        // Named in a condition, and read by another.
        (
            "(rule (deduce (?p :post/tags ?n)) (?p :post/title _) (?p :post/tag ?t) (?n = (count ?t)))",
            "count",
            "?t",
            "(?p :post/tag* ?t)",
        ),
        (
            "(query (deduce (my:row :my/row* [?p])) (?p :post/title _) (?p :post/tag ?t) (?n = (count ?t)) (?n > 0))",
            "count",
            "?t",
            "(?p :post/tag* ?t)",
        ),
        // One of an owner who is one of a todo.
        (
            "(query (deduce (my:row :my/row* [?todo (count ?team)]))
               (?todo :todo/owner _) (?todo :todo/owner ?o) (?o :person/team ?team))",
            "count",
            "?team",
            "(?o :person/team* ?team)",
        ),
        // A count named, and read by another condition too, in its author's names.
        (
            "(rule (deduce (?p :post/all {:n ?n})) (?p :post/title _) (?p :post/tag ?t)
               (?n = (count ?t)) (unless (?n = 9)))",
            "count",
            "?t",
            "(?p :post/tag* ?t)",
        ),
        // A list, ordered by what each thing has one of, and a tuple of bare values.
        (
            "(rule (deduce (?p :post/all (list ?t :by ?title)))
               (?p :post/title ?title) (?p :post/tag ?t))",
            "list",
            "?t",
            "(?p :post/tag* ?t)",
        ),
        (
            "(rule (deduce (?p :post/all {:tags [... (distinct ?t)]})) (?p :post/title _) (?p :post/tag ?t))",
            "distinct",
            "?t",
            "(?p :post/tag* ?t)",
        ),
        // One that may be missing is one at most.
        (
            "(query (deduce (my:row :my/row* [?p (count ?t)])) (?p :post/title _) (?p :post/tag (option ?t)))",
            "count",
            "?t",
            "(?p :post/tag* (option ?t))",
        ),
        // What is worked out of one is one, and no star makes it more.
        (
            "(query (deduce (my:row :my/row* [?p (max ?up)])) (?p :post/title ?t) (?t text-upper-case ?up))",
            "max",
            "?up",
            "",
        ),
        // A record of what is one each.
        (
            "(query (deduce (my:row :my/row* [?p (distinct [?title ?t])]))
               (?p :todo/owner _) (?p :post/title ?title) (?p :post/tag ?t))",
            "distinct",
            "[?title ?t]",
            "(?p :post/tag* ?t)",
        ),
        // The one a field of a record is picked by.
        (
            "(rule (deduce (?s :shop/newest (max {:at ?at :item ?i} :by ?at))) (?s :person/team ?i) (?i :item/at ?at))",
            "max",
            "?at",
            "(?i :item/at* ?at)",
        ),
        // In a page, and in a row of it.
        (
            "(view/html (?p :post/page [:p (count ?t)]) (?p :post/title _) (?p :post/tag ?t))",
            "count",
            "?t",
            "(?p :post/tag* ?t)",
        ),
        (
            "(view/html (?p :post/page [:ul ... (distinct [:li ?o (count ?team)])])
               (?p :post/title _) (_ :todo/owner ?o) (?o :person/team ?team))",
            "count",
            "?team",
            "(?o :person/team* ?team)",
        ),
    ] {
        let refused = refusal(text)?;
        assert!(
            matches!(&refused, Some(Error::GathersOne(by, gathered, starred))
                if by == word && gathered == of && starred == line),
            "{text}: {refused:?}"
        );
    }
    Ok(())
}

/// Beside an item where a shop has several, that is what is refused, and not that
/// each item has one time to count.
#[dialog_common::test]
async fn it_says_first_that_a_field_beside_has_several() -> Result<()> {
    for word in ["count", "distinct"] {
        let text = format!(
            "(rule (deduce (?s :shop/newest {{:item ?i :at ({word} ?at)}}))
               (_ :item/shop ?s) (?i :item/shop ?s) (?i :item/at ?at))"
        );
        let refused = refusal(&text)?;
        assert!(
            matches!(&refused, Some(Error::Shape(ShapeError::Undetermined(of))) if of == "i"),
            "{text}: {refused:?}"
        );
    }
    Ok(())
}

/// A count of the very thing the head is of is told as that: a star would not
/// make it more.
#[dialog_common::test]
async fn it_says_that_the_head_is_of_what_it_counts() -> Result<()> {
    for word in ["count", "distinct"] {
        let text = format!("(rule (deduce (?p :post/all ({word} ?p))) (?p :post/tag ?t))");
        let refused = refusal(&text)?;
        assert!(
            matches!(&refused, Some(Error::Shape(ShapeError::Beside(_, of))) if of == "p"),
            "{text}: {refused:?}"
        );
    }
    Ok(())
}

/// The message says why, and both lines its author may have meant.
#[dialog_common::test]
async fn it_shows_the_line_to_write() -> Result<()> {
    let refused = refusal(COUNTS)?.context("it is refused")?;
    assert_eq!(
        refused.to_string(),
        "(count ?t) gathers one value at most: what it gathers is read by a name with no `*`, \
         which gives one value for each thing the head is of. To gather each of them, write \
         (?p :post/tag* ?t). Where one is meant, write ?t in its place"
    );
    Ok(())
}

/// Read by two names, the line shown is the same in whatever order they stand.
#[dialog_common::test]
async fn it_shows_one_line_in_any_order() -> Result<()> {
    let (title, tag) = ("(?p :post/title ?t)", "(?p :post/tag ?t)");
    for read in [format!("{title} {tag}"), format!("{tag} {title}")] {
        let refused = refusal(&format!("(rule (deduce (?p :post/most (max ?t))) {read})"))?;
        assert!(
            matches!(&refused, Some(Error::GathersOne(_, _, line)) if line == "(?p :post/tag* ?t)"),
            "{read}: {refused:?}"
        );
    }
    Ok(())
}

/// What its author calls `?v`, as a gather lifted out of the conditions is called
/// inside, is shown as they wrote it, beside another gather too.
#[dialog_common::test]
async fn it_shows_the_line_of_a_variable_called_v() -> Result<()> {
    for (text, of, line) in [
        (
            "(rule (deduce (?p :post/tags (count ?v))) (?p :post/title _) (?p :post/tag ?v))",
            "?v",
            "(?p :post/tag* ?v)",
        ),
        (
            "(rule (deduce (?p :post/all (distinct ?v))) (?p :post/title _) (?p :post/tag ?v))",
            "?v",
            "(?p :post/tag* ?v)",
        ),
        (
            "(rule (deduce (?p :post/all [... (distinct ?v)])) (?p :post/title _) (?p :post/tag ?v))",
            "?v",
            "(?p :post/tag* ?v)",
        ),
        (
            "(rule (deduce (?p :post/all {:k (count ?v)})) (?p :post/title _) (?p :post/tag ?v))",
            "?v",
            "(?p :post/tag* ?v)",
        ),
        (
            "(query (deduce (my:row :my/row* [?p (count ?v)])) (?p :post/title _) (?p :post/tag ?v))",
            "?v",
            "(?p :post/tag* ?v)",
        ),
        (
            "(rule (deduce (?p :post/tags ?n)) (?p :post/title _) (?p :post/tag ?v) (?n = (count ?v)))",
            "?v",
            "(?p :post/tag* ?v)",
        ),
        // Another is called so, and is not what is gathered.
        (
            "(rule (deduce (?p :post/all {:n ?n :v ?v})) (?p :post/title ?v) (?p :post/tag ?t) (?n = (count ?t)))",
            "?t",
            "(?p :post/tag* ?t)",
        ),
    ] {
        let refused = refusal(text)?;
        assert!(
            matches!(&refused, Some(Error::GathersOne(_, a, b)) if a == of && b == line),
            "{text}: {refused:?}"
        );
    }
    Ok(())
}

/// Each line a refusal shows is taken, and gathers all.
#[dialog_common::test]
async fn it_gathers_all_with_the_star() -> Result<()> {
    for (text, read, expected) in [
        (
            "(rule (deduce (?p :post/tags (count ?t))) (?p :post/title _) (?p :post/tag* ?t))",
            "(?p :post/tags ?n)",
            vec!["(p:1 :post/tags 2)", "(p:2 :post/tags 0)"],
        ),
        (
            "(rule (deduce (?p :post/most (max ?t))) (?p :post/tag* ?t))",
            "(?p :post/most ?t)",
            vec!["(p:1 :post/most \"y\")"],
        ),
    ] {
        let mut notebook = notebook().await?;
        notebook.submit(text).await?;
        let mut rows = notebook.submit(read).await?.0;
        rows.sort();
        assert_eq!(rows, expected, "{text}");
        let told = notebook.submit(WARNING).await?.0;
        assert_eq!(told, Vec::<String>::new(), "{text}");
    }
    Ok(())
}

/// A plain name gives many where many things are read by it, and a constant is
/// one whatever the star: each of these is taken and answers, and nothing is
/// warned of once it is stored.
#[dialog_common::test]
async fn it_takes_a_gather_of_many_things() -> Result<()> {
    for (text, expected) in [
        // Of no group: every post's tag.
        ("(query (deduce (my:row :my/row* [(count ?t)])) (?p :post/tag ?t))", vec!["[1]"]),
        // The items of a shop, each with the one shop it has.
        (
            "(query (deduce (my:row :my/row* [?s (count ?i)])) (_ :item/shop ?s) (?i :item/shop ?s) (?i :item/at _))",
            vec!["[s:1 2]"],
        ),
        // The time each item has, and the item beside the greatest.
        (
            "(rule (deduce (?s :shop/newest (max {:at ?at :item ?i} :by ?at))) (?i :item/shop ?s) (?i :item/at ?at))
             (?s :shop/newest ?r)",
            vec!["(s:1 :shop/newest {:at 2 :item i:2})"],
        ),
        // Todos of a team, through each owner.
        (
            "(query (deduce (my:row :my/row* [?team (count ?todo)]))
               (_ :person/team ?team) (?o :person/team ?team) (?todo :todo/owner ?o))",
            vec!["[team:1 2]"],
        ),
        // A constant says nothing of a star.
        (
            "(query (deduce (my:row :my/row* [?p (count ?one)])) (?p :post/title \"A\") (?one = 1))",
            vec!["[p:1 1]"],
        ),
    ] {
        let mut notebook = notebook().await?;
        let (rows, _) = notebook
            .submit(text)
            .await
            .with_context(|| text.to_string())?;
        assert_eq!(rows, expected, "{text}");
        let told = notebook.submit(WARNING).await?.0;
        assert_eq!(told, Vec::<String>::new(), "{text}");
    }
    Ok(())
}

/// A page draws a line where a value is there and none where it is not: a spread
/// of one is how that is said, and gathers nothing.
#[dialog_common::test]
async fn it_takes_a_spread_of_one() -> Result<()> {
    let mut notebook = notebook().await?;
    for text in [
        "(view/html (?p :post/page [:div [:h1 ?title] ... (distinct [:b ?t])])
           (?p :post/title ?title) (?p :post/tag ?t))",
        // A value among others, as a page holds another view that may be missing.
        "(rule (deduce (?p :post/all [:tags ?title ... (distinct ?t)]))
           (?p :post/title ?title) (?p :post/tag ?t))",
    ] {
        notebook.submit(text).await?;
    }
    assert_eq!(notebook.submit(WARNING).await?.0, Vec::<String>::new());
    Ok(())
}

/// A list is refused with the one value in a tuple, which is what it would be.
#[dialog_common::test]
async fn it_shows_a_list_of_one_as_a_tuple() -> Result<()> {
    let refused = refusal(
        "(rule (deduce (?p :post/all (list ?t :by ?title)))
           (?p :post/title ?title) (?p :post/tag ?t))",
    )?;
    let refused = refused.context("it is refused")?.to_string();
    assert!(
        refused.starts_with("(list ?t :by …) gathers one value at most"),
        "{refused}"
    );
    assert!(refused.ends_with("write [?t] in its place"), "{refused}");
    Ok(())
}

/// A rule that is there already goes on answering, whoever wrote it, and
/// `dialog.rule/warning` tells of it: one moved from 0.5, which the check takes
/// with a warning, and the same one pulled from the peer that moved it.
#[dialog_common::test]
async fn it_runs_one_that_is_stored_or_a_peers() -> Result<()> {
    let (mut one, mut other) = Notebook::open_two().await?;
    for notebook in [&mut one, &mut other] {
        notebook.submit(CLAIMS).await?;
    }
    one.submit(DATA).await?;
    one.moving()?;
    one.submit(CLAIMS).await?;
    let (_, said) = one.submit(COUNTS).await?;
    assert!(
        said.iter()
            .any(|said| said.message.contains("gathers one value at most")
                && said.message.contains("(?p :post/tag* ?t)")),
        "{said:?}"
    );
    other
        .branch
        .set_upstream(&one.branch)
        .perform(&other.operator)
        .await?;
    other
        .branch
        .pull(dialog_repository::Download::MinimalRanges)
        .perform(&other.operator)
        .await?;
    for notebook in [&mut one, &mut other] {
        notebook.reopen(&[CLAIMS])?;
        let mut rows = notebook.submit("(?p :post/tags ?n)").await?.0;
        rows.sort();
        assert_eq!(rows, ["(p:1 :post/tags 1)", "(p:2 :post/tags 0)"]);
        let titles = notebook.submit("(p:1 :post/title ?t)").await?.0;
        assert_eq!(titles, ["(p:1 :post/title \"A\")"]);
        let aside = "(concept :rule/quarantined :the dialog.rule/quarantined :as entity)
                     (?r :rule/quarantined* ?v)";
        assert_eq!(notebook.submit(aside).await?.0, Vec::<String>::new());
        let told = notebook.submit(WARNING).await?.0;
        assert!(
            matches!(told.as_slice(), [why] if why.contains(
                "gathers-one: `count` of app.post/tag gathers one value at most")),
            "{told:?}"
        );
    }
    Ok(())
}

/// A stored macro that writes such a rule is refused where it is used.
#[dialog_common::test]
async fn it_refuses_what_a_stored_macro_gathers_so() -> Result<()> {
    let mut notebook = notebook().await?;
    notebook
        .submit(
            "(rule (deduce (?form :syntax-expansion*
                 `(rule (deduce (?p ?into (count ?t))) (?p :post/title _) (?p :post/tag ?t))))
               (?form :syntax-form `(app/counted ?into)))",
        )
        .await?;
    notebook.reopen(&[CLAIMS])?;
    let refused = notebook.submitted("(app/counted :post/tags)").await;
    let refused = refused.err().context("the use is refused")?;
    assert!(
        matches!(refused.downcast_ref::<Error>(), Some(Error::GathersOne(word, ..)) if word == "count"),
        "{refused:#}"
    );
    Ok(())
}
