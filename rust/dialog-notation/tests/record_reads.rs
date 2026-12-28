//! A record read whole is of the type its claim gives it, as a value of one
//! word is, and as a record read by its members is: what is stored there of
//! another type, by a fact or a rule through another claim, is no match (#1891, #2159).

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context, Result};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = "(concept :s/pick :the x.s/pick :as {:rank natural :state [:a :b]})
    (concept :s/other :the x.s/pick :as {:rank text :state any})
    (concept :s/any :the x.s/pick :as any)
    (concept :s/in :the x.s/in :as {:rank text :state any})";

async fn notebook() -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    let (_, refused) = notebook.submitted(CLAIMS).await?;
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
            "(select (?s :s/any ({:rank natural :state (option [:a :b])} ?v)))",
            "(select (?s :s/any* ({:state (option [:b :a]) :rank natural} ?v)))",
            "(select (?s :s/any ({:rank natural :state (option [:a :b])} _)))",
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
            ("(select (?s :s/any _) (unless (?s :s/pick _)))", !holds),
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
