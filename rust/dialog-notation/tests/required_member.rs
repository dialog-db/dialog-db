//! A premise that reads a member of a record holds only where the record
//! has the member, also where another premise reads the member's variable
//! as one that may be missing. A record that is built leaves such a member
//! out.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = "
    (claim (:todo/title text) :app.todo/title)
    (claim (:todo/flag text) :app.todo/flag)
    (claim (:todo/raw any) :app.todo/raw)";

/// `t:1` has a flag, in its record too; `t:2` has none in either; `t:3` has
/// one in its record alone, and `t:4` one that its record lacks.
const TODOS: &str = r#"
    (assert (t:1 :todo/title "a")) (assert (t:1 :todo/flag "f"))
    (assert (t:1 :todo/raw {:x "a" :y "f" :in {:y "f"}}))
    (assert (t:2 :todo/title "b")) (assert (t:2 :todo/raw {:x "b" :in {:x "b"}}))
    (assert (t:3 :todo/title "c")) (assert (t:3 :todo/raw {:x "c" :y "f" :in {:y "f"}}))
    (assert (t:4 :todo/title "d")) (assert (t:4 :todo/flag "f"))
    (assert (t:4 :todo/raw {:x "d" :in {:x "d"}}))"#;

/// What `:c/read` answers where its body is `premises`, once for each
/// order of them; every order answers alike.
async fn answers(head: &str, premises: &[&str]) -> Result<Vec<String>> {
    let mut answers: Option<Vec<String>> = None;
    for turn in 0..premises.len() {
        for reversed in [false, true] {
            let mut body = premises.to_vec();
            body.rotate_left(turn);
            if reversed {
                body.reverse();
            }
            let concept = format!("(concept (?t :c/read {head}) {})", body.join(" "));
            let mut notebook = Notebook::open().await?;
            notebook.submit(CLAIMS).await?;
            notebook.submit(TODOS).await?;
            notebook.submit(&concept).await?;
            let mut rows = notebook.submit("(select (?t :c/read ?v))").await?.0;
            rows.sort();
            match &answers {
                Some(answers) => assert_eq!(&rows, answers, "{concept}"),
                None => answers = Some(rows),
            }
        }
    }
    Ok(answers.unwrap_or_default())
}

const FIRST: &str = r#"(t:1 :c/read {:x "a" :y "f"})"#;

/// Each spelling of a premise that reads the member, beside an optional read
/// of its variable: the member written with no type and with one, a member of
/// a record within the record, and a record bound to a variable first.
#[dialog_common::test]
async fn it_requires_a_member_a_premise_reads() -> Result<()> {
    let optional = "(?t :todo/flag (option ?y))";
    for reads in [
        &["(?t :todo/raw {:y ?y})"][..],
        &["(?t :todo/raw {:y (text ?y)})"],
        &["(?t :todo/raw {:in {:y ?y}})"],
        &["(?t :todo/raw ?r)", "(?r = {:x ?a :y ?y :in ?i})"],
        &["(?t :todo/raw ?r)", "({:x ?a :y ?y :in ?i} = ?r)"],
        &[
            "(?t :todo/raw ?r)",
            "(?r = ?s)",
            "(?s = {:x ?a :y ?y :in ?i})",
        ],
        &[
            "(?t :todo/raw ?r)",
            "(?r = {:x ?a :y ?b :in ?s})",
            "(?s = {:y ?y})",
        ],
    ] {
        let mut premises = vec!["(?t :todo/title ?x)", optional];
        premises.extend(reads);
        let rows = answers("{:x ?x :y ?y}", &premises).await?;
        assert_eq!(rows, [FIRST], "{reads:?}");
    }
    Ok(())
}

/// A member read as one that may be missing is not required, and a record
/// that is built is without the member that is missing.
#[dialog_common::test]
async fn it_builds_a_record_without_a_missing_member() -> Result<()> {
    let all = [
        FIRST,
        r#"(t:2 :c/read {:x "b"})"#,
        r#"(t:3 :c/read {:x "c"})"#,
        r#"(t:4 :c/read {:x "d" :y "f"})"#,
    ];
    let optional = "(?t :todo/flag (option ?y))";
    let rows = answers("{:x ?x :y ?y}", &["(?t :todo/title ?x)", optional]).await?;
    assert_eq!(rows, all);
    let bound = ["(?t :todo/title ?x)", optional, "(?r = {:x ?x :y ?y})"];
    assert_eq!(answers("?r", &bound).await?, all);
    let twice = [
        "(?t :todo/title ?x)",
        optional,
        "(?r = {:x ?x :y ?y})",
        "(?s = ?r)",
    ];
    assert_eq!(answers("?s", &twice).await?, all);
    let read = [
        "(?t :todo/title ?x)",
        "(?t :todo/raw {:y (option (text ?y))})",
    ];
    assert_eq!(
        answers("{:x ?x :y ?y}", &read).await?,
        [
            FIRST,
            r#"(t:2 :c/read {:x "b"})"#,
            r#"(t:3 :c/read {:x "c" :y "f"})"#,
            r#"(t:4 :c/read {:x "d"})"#,
        ]
    );
    Ok(())
}
