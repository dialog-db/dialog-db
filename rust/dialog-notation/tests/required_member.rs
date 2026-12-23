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
    Ok(())
}

/// The record is a concept's no claim is written for, whose member may be
/// missing: a reader that asks for the member leaves the subject out, in
/// every order of its premises and whichever concept is defined first.
#[dialog_common::test]
async fn it_requires_the_member_of_a_concept_with_no_claim() -> Result<()> {
    let concept = "(concept (?t :c/oth {:x ?x :y (option ?y)})
           (?t :todo/title ?x) (?t :todo/other (option ?y)))";
    let premises = [
        "(?t :todo/title ?x)",
        "(?t :todo/flag (option ?y))",
        "(?t :c/oth {:y ?y})",
    ];
    for order in [
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ] {
        let when = order.map(|at: usize| premises[at]).join(" ");
        let reader = format!("(concept (?t :c/read {{:x ?x :y ?y}}) {when})");
        for documents in [
            vec![format!("{concept} {reader}")],
            vec![format!("{reader} {concept}")],
            vec![concept.to_string(), reader.clone()],
        ] {
            let mut notebook = Notebook::open().await?;
            notebook
                .submit(
                    r#"(claim (:todo/title text) :xyz.todo/title)
                       (claim (:todo/flag text) :xyz.todo/flag)
                       (claim (:todo/other text) :xyz.todo/other)
                       (assert (t:1 :todo/title "has both"))
                       (assert (t:1 :todo/flag "f"))
                       (assert (t:1 :todo/other "f"))
                       (assert (t:2 :todo/title "has none"))
                       (assert (t:3 :todo/title "has a flag"))
                       (assert (t:3 :todo/flag "f"))"#,
                )
                .await?;
            for document in &documents {
                notebook.submit(document).await?;
            }
            assert_eq!(
                notebook.submit("(select (?t :c/read ?v))").await?.0,
                [r#"(t:1 :c/read {:x "has both" :y "f"})"#],
                "{documents:?}"
            );
        }
    }
    Ok(())
}
