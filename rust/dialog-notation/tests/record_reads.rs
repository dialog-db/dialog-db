//! A record read whole is of the type its claim gives it, as a value of one
//! word is, and as a record read by its members is: what is stored there of
//! another type, by a fact or a rule through another claim, is no match (#1891, #2159).

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context, Result};

#[path = "support/session.rs"]
mod session;
use dialog_notation::Error;
use session::Notebook;

const CLAIMS: &str = "(concept :s/pick :the x.s/pick :as {:rank natural :state #[:a :b]})
    (concept :s/other :the x.s/pick :as {:rank text :state any})
    (concept :s/any :the x.s/pick :as any)
    (concept :s/in :the x.s/in :as {:rank text :state any})";

async fn notebook() -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    let (_, refused) = notebook.submit(CLAIMS).await?;
    assert!(refused.is_empty(), "{refused:?}");
    Ok(notebook)
}

async fn rows(notebook: &mut Notebook, read: &str) -> Result<usize> {
    let (rows, refused) = notebook
        .submitted(read)
        .await
        .with_context(|| read.to_string())?;
    assert!(refused.is_empty(), "{read}: {refused:?}");
    Ok(rows.len())
}

/// An author may say the type of a record beside what reads it, whatever the
/// relation's claim says.
#[dialog_common::test]
async fn it_reads_a_record_by_the_type_written_on_it() -> Result<()> {
    for (value, holds) in [
        ("{:rank 1 :state :a}", true),
        ("{:rank 1 :state :a :more \"m\"}", true),
        ("{:rank 1}", true),
        ("{:rank \"p\" :state :a}", false),
        ("{:rank 1 :state :z}", false),
        ("{:state :a}", false),
        ("4", false),
    ] {
        let mut notebook = notebook().await?;
        let written = format!("(assert (s:1 :s/any {value}))");
        let (_, refused) = notebook.submitted(&written).await?;
        assert!(refused.is_empty(), "{written}: {refused:?}");
        for read in [
            "(select (?s :s/any ({:rank natural :state (option #[:a :b])} ?v)))",
            "(select (?s :s/any* ({:state (option #[:b :a]) :rank natural} ?v)))",
            "(select (?s :s/any ({:rank natural :state (option #[:a :b])} _)))",
        ] {
            let found = rows(&mut notebook, read).await?;
            assert_eq!(found, usize::from(holds), "{value}: {read}");
        }
    }
    Ok(())
}

/// What a claim types is read whole by that type: a value that a
/// fact or a rule gave the relation through another claim is no match, and
/// that claim still answers it.
#[dialog_common::test]
async fn it_reads_a_whole_record_by_its_claim() -> Result<()> {
    for (written, holds) in [
        ("(assert (s:1 :s/pick {:rank 1 :state :a}))", true),
        ("(assert (s:1 :s/any {:rank 1 :state :a :more 2}))", true),
        ("(assert (s:1 :s/other {:rank \"p\" :state :a}))", false),
        ("(assert (s:1 :s/any {:rank 1 :state :z}))", false),
        ("(assert (s:1 :s/any {:rank 1}))", false),
        ("(assert (s:1 :s/any 4))", false),
        (
            "(rule (deduce (?s :s/any {:rank ?r :state ?c})) (?s :s/in {:rank ?r :state ?c}))
             (assert (s:1 :s/in {:rank \"p\" :state :a}))",
            false,
        ),
    ] {
        let mut notebook = notebook().await?;
        let (_, refused) = notebook
            .submitted(written)
            .await
            .with_context(|| written.to_string())?;
        assert!(refused.is_empty(), "{written}: {refused:?}");
        for (read, found) in [
            ("(select (?s :s/pick ?v))", holds),
            ("(select (?s :s/pick* ?v))", holds),
            ("(select (?s :s/pick _))", holds),
            ("(select (s:1 :s/pick ?v))", holds),
            ("(select (?s :s/any ?v))", true),
            (
                "(select {:s ?s} (?s :s/any _) (unless (?s :s/pick _)))",
                !holds,
            ),
        ] {
            let rows = rows(&mut notebook, read).await?;
            assert_eq!(rows, usize::from(found), "{written}: {read}");
        }
    }
    Ok(())
}

/// A member its claim types `any` holds every value there is, a composite
/// among them, whether a fact or a rule gave it.
#[dialog_common::test]
async fn it_reads_a_member_of_any_type_whole() -> Result<()> {
    let mut wrong = Vec::new();
    for value in ["1", "\"p\"", ":a", "2.5", "[:p \"x\"]", "#{1 2}", "{:n 1}"] {
        for (from, written) in [
            (
                "a fact",
                format!("(assert (s:1 :s/in {{:rank \"p\" :state {value}}}))"),
            ),
            (
                "a rule",
                format!(
                    "(rule (deduce (?s :s/in {{:rank ?r :state {value}}})) (?s :s/any ?r))
                     (assert (s:1 :s/any \"p\"))"
                ),
            ),
        ] {
            let mut notebook = notebook().await?;
            let (_, refused) = notebook
                .submitted(&written)
                .await
                .with_context(|| written.clone())?;
            assert!(refused.is_empty(), "{written}: {refused:?}");
            for read in [
                "(select (?s :s/in ?v))",
                "(select (?s :s/in {:rank ?r :state ?v}))",
            ] {
                let found = rows(&mut notebook, read).await?;
                if found != 1 {
                    wrong.push(format!("{value} of {from}: {read}: {found}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// A rule that concludes through one concept is judged by no other of the same
/// attribute, and what it concludes of another type than a claim gives is no match of a read
/// through that claim, whole, by its members, of one subject or of a listing
/// (#2159). What the claim describes is.
#[dialog_common::test]
async fn it_leaves_out_what_a_rule_concludes_of_another_type() -> Result<()> {
    const MORE: &str = "(concept :s/n :the x.s/n :as natural)
        (concept :s/c :the x.s/c :as #[:a :b])
        (concept :s/n-every :the x.s/n :as any)
        (concept :s/c-every :the x.s/c :as any)";
    let from = "(?s :s/in {:rank ?r :state ?c})";
    let mut wrong = Vec::new();
    for (head, rank, state, whole, by_name) in [
        ("{:rank ?r :state ?c}", "\"p\"", ":a", false, false),
        ("{:rank (min ?r) :state ?c}", "\"p\"", ":a", false, false),
        ("{:rank 1 :state ?c}", "\"p\"", ":z", false, false),
        ("{:rank 1 :state ?c}", "\"p\"", ":b", true, true),
        ("{:rank 1}", "\"p\"", ":a", false, false),
        ("?r", "\"p\"", ":a", false, false),
    ] {
        let mut notebook = notebook().await?;
        // A least is of each that is held.
        let star = if head.contains("min") { "*" } else { "" };
        let written = format!(
            "(rule (deduce (?s :s/any {head})) (?s :s/in{star} {{:rank ?r :state ?c}}))
             (assert (s:1 :s/in {{:rank {rank} :state {state}}}))"
        );
        let (_, refused) = notebook
            .submit(&written)
            .await
            .with_context(|| written.clone())?;
        assert!(refused.is_empty(), "{written}: {refused:?}");
        for (read, holds) in [
            ("(select (?s :s/pick ?v))", whole),
            ("(select (s:1 :s/pick ?v))", whole),
            ("(select (?s :s/pick* ?v))", whole),
            ("(select (?s :s/pick {:rank ?r :state ?c}))", by_name),
            (
                "(select (?s :s/pick {:state _}))",
                state != ":z" && head.contains(":state"),
            ),
            // A member the pattern does not name is held to nothing.
            (
                "(select (?s :s/pick {:rank ?r}))",
                head.starts_with("{:rank 1"),
            ),
            ("(select (?s :s/any ?v))", true),
        ] {
            let found = rows(&mut notebook, read).await?;
            if found != usize::from(holds) {
                wrong.push(format!("{head} of {rank} {state}: {read}: {found}"));
            }
        }
    }
    for (relation, value, holds) in [
        ("n", "?r", false),
        ("n", "4", true),
        ("c", ":z", false),
        ("c", ":b", true),
        ("c", "?r", false),
    ] {
        let mut notebook = notebook().await?;
        notebook.submit(MORE).await?;
        let written = format!(
            "(rule (deduce (?s :s/{relation}-every {value})) {from})
             (assert (s:1 :s/in {{:rank \"p\" :state :a}}))"
        );
        notebook
            .submit(&written)
            .await
            .with_context(|| written.clone())?;
        for (read, holds) in [
            (format!("(select (?s :s/{relation} ?v))"), holds),
            (format!("(select (s:1 :s/{relation} ?v))"), holds),
            (format!("(select (?s :s/{relation}* ?v))"), holds),
            (format!("(select (?s :s/{relation}-every ?v))"), true),
        ] {
            let found = rows(&mut notebook, &read).await?;
            if found != usize::from(holds) {
                wrong.push(format!("{relation} {value}: {read}: {found}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// Where nothing is read a record types nothing, and is refused as a listing is;
/// and where a constant or a record of another type is what it types, the rule
/// would hold of nothing.
#[dialog_common::test]
async fn it_refuses_a_record_that_types_no_read() -> Result<()> {
    let typed = "({:rank text} ?v)";
    for text in [
        "(rule (deduce (?s :s/any TYPED)) (?s :s/in ?v))",
        "(deduce {:when #{(?s :s/in ?v)} :assert #{(?s :s/any TYPED)}})",
        "(induce {:when #{(?s :s/in ?v)} :assert #{(?s :s/any TYPED)}} @name :app.s/i)",
        "(rule (?s :s/in ?v) (assert (?s :s/any TYPED)) @name :app.s/e)",
        "(assert (s:1 :s/any TYPED))",
    ] {
        let mut notebook = notebook().await?;
        let text = text.replace("TYPED", typed);
        let refused = notebook.submitted(&text).await.expect_err(&text);
        assert!(
            matches!(refused.downcast_ref::<Error>(), Some(Error::TypesNoRead(form, _))
                if form == typed),
            "{text}: {refused:?}"
        );
    }
    let mut notebook = notebook().await?;
    let tied = format!("(rule (deduce (?s :s/pick* 1)) (?s :s/any {typed}) (?v = 5))");
    let refused = notebook.submitted(&tied).await.expect_err(&tied);
    assert!(
        matches!(refused.downcast_ref::<Error>(), Some(Error::Refused(why))
            if why.contains("would hold of nothing")),
        "{refused:?}"
    );
    Ok(())
}

/// A listed member read by its name is one of its cases. The record is elected
/// first, and the member read of the one elected. Under `option` a member that is
/// not there gives a row, and one of another case or another type none, whatever
/// type it is read by.
#[dialog_common::test]
async fn it_reads_a_listed_member_by_its_cases() -> Result<()> {
    const ELECTS: &str =
        "(concept :s/note :the x.s/note :as {:state (option #[:a :b]) :rank natural})
        (concept :s/noted :the x.s/note :as {:state #[:a :b] :rank natural})
        (concept :s/note-any :the x.s/note :as any)
        (concept :s/out :the x.s/out :as any)";
    for (stored, rows, may) in [
        (&["{:rank 1 :state :a}"][..], 1, ":a"),
        (&["{:rank 1 :state :z}"], 0, ""),
        (&["{:rank 1}"], 0, ":none"),
        // The last is elected, listed or not.
        (&["{:rank 1 :state :a}", "{:rank 1 :state :z}"], 0, ""),
        (&["{:rank 1 :state :z}", "{:rank 1 :state :b}"], 1, ":b"),
    ] {
        let mut notebook = notebook().await?;
        notebook.submit(ELECTS).await?;
        notebook
            .submit(
                "(rule (deduce (?s :s/out ?v))
                   (?s :s/note {:rank _ :state (option ?c)})
                   ({:source ?c :fallback :none} coalesce ?v))",
            )
            .await?;
        for value in stored {
            notebook
                .submit(&format!("(assert (s:1 :s/note-any {value}))"))
                .await?;
        }
        let (found, _) = notebook
            .submit("(select (?s :s/noted {:state ?c}))")
            .await?;
        assert_eq!(found.len(), rows, "{stored:?}: {found:?}");
        let (found, _) = notebook.submit("(select (?s :s/noted {:rank ?r}))").await?;
        assert_eq!(found.len(), 1, "{stored:?}: {found:?}");
        let (found, _) = notebook.submit("(select (?s :s/out ?v))").await?;
        let expected: Vec<String> = match may {
            "" => Vec::new(),
            may => vec![format!("(s:1 :s/out {may})")],
        };
        assert_eq!(found, expected, "{stored:?}");
    }
    Ok(())
}
