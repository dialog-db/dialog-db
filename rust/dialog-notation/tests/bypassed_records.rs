//! A record saved whole where a rule puts it together from facts (#2665): it
//! is stored, and the author is shown the fields to save instead.

use anyhow::Result;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const CONCEPTS: &str = "(concept :task/title :the d.task/title :as text)
    (concept :task/done :the d.task/done :as boolean)
    (concept :task/note :the d.task/note :as text)
    (concept :app/task :the d.app/task :as {:done boolean :note (option text) :title text})
    (concept :list/song :the d.list/song :as text)
    (concept :app/list :the d.app/list :as {})
    (concept :task/for :the d.task/for :as entity)
    (concept :app/close :the d.app/close :as {:title text})
    (concept :old/task :the d.old/task :as {:done boolean :title text})";

const TASK: &str =
    "(rule (deduce (?this :app/task {:done ?done :note (option ?note) :title ?title}))
    (?this :task/title ?title :in _)
    (?this :task/done ?done :in _)
    (?this :task/note (option ?note) :in _))";
const LIST: &str = "(rule (deduce (?this :app/list {})) (?this :list/song _ :in _))";
const STORE: &str = r#"(assert (task:1 :app/task {:title "Milk" :done false}))"#;
const READ: &str = "(select (?task :app/task ?is))";

/// The warnings `text` gets that speak of a record saved whole.
fn told(said: &[dialog_notation::Diagnostic]) -> Vec<String> {
    let whole = said
        .iter()
        .filter(|said| said.message.contains("stores a whole"));
    whole.map(|said| said.message.clone()).collect()
}

async fn holding(texts: &[&str]) -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CONCEPTS).await?;
    for text in texts {
        notebook.submit(text).await?;
    }
    Ok(notebook)
}

/// The warning shows the text that saves the fields, and that text does what it
/// is shown for: each field is read, and one changed later is in the record.
#[dialog_common::test]
async fn it_shows_the_fields_to_save_instead() -> Result<()> {
    let mut notebook = holding(&[TASK]).await?;
    let (_, said) = notebook.submit(STORE).await?;
    let said = told(&said);
    assert_eq!(said.len(), 1, "{said:?}");
    for named in ["`:task/title`", "`:task/done`", "`:task/note`"] {
        assert!(said[0].contains(named), "{named}: {said:?}");
    }
    let instead = r#"(assert (task:1 :task/title "Milk" :task/done false))"#;
    assert!(said[0].contains(&format!("`{instead}`")), "{said:?}");

    // It is stored all the same, and what is said of it is so.
    let whole = r#"(task:1 :app/task {:done false :title "Milk"})"#;
    assert_eq!(notebook.submit(READ).await?.0, [whole]);
    let titles = "(select (?task :task/title ?title))";
    assert_eq!(notebook.submit(titles).await?.0, Vec::<String>::new());
    let done = "(assert (task:1 :task/done true))";
    let (_, said) = notebook.submit(done).await?;
    assert_eq!(told(&said), Vec::<String>::new());
    assert_eq!(notebook.submit(READ).await?.0, [whole]);

    let mut notebook = holding(&[TASK]).await?;
    let (_, said) = notebook.submit(instead).await?;
    assert_eq!(told(&said), Vec::<String>::new());
    assert_eq!(notebook.submit(READ).await?.0, [whole]);
    notebook.submit(done).await?;
    assert_eq!(
        notebook.submit(READ).await?.0,
        [r#"(task:1 :app/task {:done true :title "Milk"})"#]
    );
    Ok(())
}

/// In one text in either order, by a rule that asserts, and of a record that
/// only says that its subject has a list.
#[dialog_common::test]
async fn it_warns_wherever_a_record_is_saved_whole() -> Result<()> {
    let closes = r#"(rule (?s :app/close! {:title ?title})
        (assert (?s :app/task {:title ?title :done true})))"#;
    for (rule, store, shown) in [
        (TASK, STORE, r#":task/title "Milk" :task/done false"#),
        (TASK, closes, ":task/title ?title :task/done true"),
        (LIST, "(assert (list:1 :app/list {}))", "`:list/song`"),
    ] {
        for text in [format!("{rule}\n{store}"), format!("{store}\n{rule}")] {
            let (_, said) = holding(&[]).await?.submit(&text).await?;
            let said = told(&said);
            assert!(
                said.len() == 1 && said[0].contains(shown),
                "{text}: {said:?}"
            );
        }
    }
    Ok(())
}

/// Where the rule asks for more than the fields saved, no text is shown: who
/// saved the fields alone would lose the record. What it reads of the subject
/// is named.
#[dialog_common::test]
async fn it_shows_no_text_that_would_lose_the_record() -> Result<()> {
    let head = "(rule (deduce (?this :old/task {:done ?done :title ?title}))
        (?this :task/title ?title) (?this :task/done ?done)";
    let given = "(rule (deduce (?this :old/task {:done true :title ?title}))
        (?this :task/title ?title)";
    let store = r#"(assert (task:1 :old/task {:title "Milk" :done false}))"#;
    let loose = "(concept :loose/task :the d.loose/task :as any)
        (rule (deduce (?this :loose/task {:done ?done :title ?title}))
          (?this :task/title ?title) (?this :task/done ?done)";
    let less = r#"(assert (task:1 :loose/task {:title "Milk"}))"#;
    for (rule, more, store, named) in [
        (head, r#"(?this :task/note "now")"#, store, "`:task/note`"),
        (head, "(?this :task/note _)", store, "`:task/note`"),
        (head, "(?other :task/for ?this)", store, "`:task/done`"),
        (head, "(unless (?this :task/note _))", store, "`:task/done`"),
        (head, r#"(?title > "A")"#, store, "`:task/done`"),
        (given, "", store, "`:task/title`"),
        (loose, "", less, "`:task/done`"),
    ] {
        let rule = format!("{rule} {more})");
        let (_, said) = holding(&[&rule]).await?.submit(store).await?;
        let said = told(&said);
        assert_eq!(said.len(), 1, "{rule}: {said:?}");
        assert!(said[0].contains(named), "{rule}: {said:?}");
        assert!(!said[0].contains("`(assert"), "{rule}: {said:?}");
    }
    Ok(())
}

/// Of several rules that put the record together, the one that holds all of it
/// is spoken of, whichever was told first.
#[dialog_common::test]
async fn it_speaks_of_the_same_rule_in_either_order() -> Result<()> {
    let titled =
        "(rule (deduce (?this :app/task {:done true :title ?title})) (?this :task/title ?title))";
    for rules in [[TASK, titled], [titled, TASK]] {
        let (_, said) = holding(&rules).await?.submit(STORE).await?;
        let said = told(&said);
        assert!(
            said.len() == 1 && said[0].contains(r#":task/title "Milk" :task/done false"#),
            "{rules:?}: {said:?}"
        );
    }
    Ok(())
}

/// A record no rule puts together, one a rule makes of another record or of
/// another subject, and one in another layer or taken back.
#[dialog_common::test]
async fn it_says_nothing_of_another_record() -> Result<()> {
    for (rule, store) in [
        (
            TASK,
            r#"(assert (task:1 :old/task {:title "Milk" :done false}))"#,
        ),
        (
            "(rule (deduce (?this :old/task {:done ?done :title ?title}))
               (?this :app/task {:done ?done :title ?title}))",
            r#"(assert (task:1 :old/task {:title "Milk" :done false}))"#,
        ),
        // The title of what it stands for, and not its own.
        (
            "(rule (deduce (?this :old/task {:done true :title ?title}))
               (?this :task/for ?other) (?other :task/title ?title))",
            r#"(assert (task:1 :old/task {:title "Milk" :done false}))"#,
        ),
        (
            TASK,
            r#"(assert (task:1 :app/task {:title "Milk" :done false} :in :session))"#,
        ),
        (
            TASK,
            r#"(retract (task:1 :app/task {:title "Milk" :done false}))"#,
        ),
    ] {
        let (_, said) = holding(&[rule]).await?.submit(store).await?;
        assert_eq!(told(&said), Vec::<String>::new(), "{rule}, {store}");
    }
    Ok(())
}

/// A rule of a peer or an earlier session, which this program never read, is
/// found in the database. It says the attributes it reads, and what they are
/// called is not looked up.
#[dialog_common::test]
async fn it_warns_of_a_rule_it_only_finds_stored() -> Result<()> {
    let mut notebook = holding(&[TASK]).await?;
    notebook.reopen(&[CONCEPTS])?;
    let (_, said) = notebook.submit(STORE).await?;
    let said = told(&said);
    assert!(
        said.len() == 1 && said[0].contains("`d.task/done`, `d.task/note`, `d.task/title`"),
        "{said:?}"
    );
    assert_eq!(
        notebook.submit(READ).await?.0,
        [r#"(task:1 :app/task {:done false :title "Milk"})"#]
    );
    Ok(())
}

/// Whose record is stored whole beside the rule that puts it together, by the
/// name of the relation the rule gives.
const BYPASSED: &str = "(concept :rule/bypassed :the dialog.rule/bypassed :as entity)
    (select (?rule :rule/bypassed* ?whose))";

/// Those of whom `notebook` reports a record.
async fn bypassed(notebook: &mut Notebook) -> Result<Vec<String>> {
    let rows = notebook.submit(BYPASSED).await?.0;
    let whose = rows
        .iter()
        .filter_map(|row| Some(row.rsplit_once(' ')?.1.trim_end_matches(')')));
    let mut whose: Vec<String> = whose.map(str::to_string).collect();
    whose.sort();
    Ok(whose)
}

/// A record that a peer stored whole arrives by a pull: nobody could warn its
/// author, so it answers as it did there, and a query is told whose it is. One
/// that is taken back is told no more, and one of a relation that no rule puts
/// together never was.
#[dialog_common::test]
async fn it_reports_a_record_that_a_peer_stored_whole() -> Result<()> {
    let mut both = Notebook::open_branches(&["here", "there"]).await?;
    let (mut there, mut here) = (both.remove(1), both.remove(0));
    for text in [
        CONCEPTS,
        TASK,
        LIST,
        r#"(assert (task:2 :task/title "Bread" :task/done true))"#,
        r#"(assert (task:3 :old/task {:title "Eggs" :done true}))"#,
    ] {
        here.submit(text).await?;
    }
    assert_eq!(bypassed(&mut here).await?, Vec::<String>::new());

    // The peer knows no rule.
    there.submit(CONCEPTS).await?;
    there.submit(STORE).await?;
    there.submit("(assert (list:1 :app/list {}))").await?;
    here.branch
        .pull(dialog_repository::Download::MinimalRanges)
        .from(&there.branch)
        .perform(&here.operator)
        .await?;
    assert_eq!(bypassed(&mut here).await?, ["list:1", "task:1"]);
    assert_eq!(
        here.submit(READ).await?.0,
        [
            r#"(task:1 :app/task {:done false :title "Milk"})"#,
            r#"(task:2 :app/task {:done true :title "Bread"})"#
        ]
    );
    let one = "(concept :rule/bypassed :the dialog.rule/bypassed :as entity)
        (select (?rule :rule/bypassed* task:1))";
    assert_eq!(here.submit(one).await?.0.len(), 1);

    here.submit("(retract (task:1 :app/task _))").await?;
    assert_eq!(bypassed(&mut here).await?, ["list:1"]);
    Ok(())
}
