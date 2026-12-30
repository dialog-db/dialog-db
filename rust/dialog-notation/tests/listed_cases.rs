//! Claims that list their cases, `:as [:open :done]`, beside the rules
//! stored over them: a stored rule does not say the cases, the claim does.
//! What the notation finds by the claim it finds beside a rule that came
//! back from the branch too, in the program that wrote it and in one that
//! pulled it.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::Error;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = r#"
(concept :job/ask :the xyz.job/ask :as [:open :done])
(concept :job/set :the xyz.job/set :as {:to [:open :done]})
(concept :job/mark :the xyz.job/mark :as [:open :done])
(concept :job/state :the xyz.job/state :as [:open :done] @description "How it stands.")
(concept :job/seen :the xyz.job/seen :as [:open :done] @description "What was seen.")
(concept :job/view :the xyz.job/view :as {:html any})
(concept :rule/invalid :the dialog.rule/invalid :as text)
(concept :rule/warning :the dialog.rule/warning :as text)
(concept :meta/description :the dialog.meta/description :as text)
"#;

/// Two commands that list their cases, a record's member and a value, each
/// issued by one rule and answered by another; a rule and a view over what
/// they write.
const RULES: &str = r#"
(induce {:when #{(?x :job/ask ?s)} :assert #{(:job/set! {:to ?s})}})
(induce {:when #{(?x :job/ask ?s)} :assert #{(:job/mark! ?s)}})
(induce {:when #{(_ :job/set! {:to ?s})} :assert #{(set:1 :job/state ?s)}})
(induce {:when #{(_ :job/mark! ?s)} :assert #{(mark:1 :job/state ?s)}})
(rule (deduce (?x :job/seen ?s)) (?x :job/state ?s))
(view/html (?x :job/view [:p ?s]) (?x :job/seen ?s))
"#;

/// What `notebook` answers of `reads`, each with the rows expected.
async fn answers(notebook: &mut Notebook, reads: &[(&str, &[&str])]) -> Result<()> {
    for (read, expected) in reads {
        assert_eq!(notebook.submit(read).await?.0, *expected, "{read}");
    }
    Ok(())
}

/// What `text` is refused with.
async fn refused(notebook: &mut Notebook, text: &str) -> Result<String> {
    let refused = match notebook.submit(text).await {
        Ok(taken) => anyhow::bail!("{text} is taken: {taken:?}"),
        Err(refused) => refused,
    };
    assert!(refused.downcast_ref::<Error>().is_some(), "{refused:?}");
    Ok(format!("{refused:#}"))
}

/// A command that lists its cases is sent by hand and by a rule and is
/// answered, none of it is stored, and the claims are found by whoever reads
/// what the rules conclude: their descriptions, the value a view shows, and
/// the refusal of a case no claim lists, which names the relation. All of it
/// is so in a program that pulled the rules and never read their text.
#[dialog_common::test]
async fn it_finds_the_claim_beside_the_rules_stored_over_it() -> Result<()> {
    let (mut here, mut peer) = Notebook::open_two().await?;
    here.submit(CLAIMS).await?;
    here.submit(RULES).await?;
    here.submit("(assert (x:1 :job/ask :done))").await?;
    let issued: &[(&str, &[&str])] = &[
        (
            "(select (?x :job/seen ?s))",
            &["(mark:1 :job/seen :done)", "(set:1 :job/seen :done)"],
        ),
        ("(select (?x :job/set* {:to ?s}))", &[]),
        ("(select (?x :job/mark* ?s))", &[]),
    ];
    answers(&mut here, issued).await?;
    here.submit("(:job/set! {:to :open})").await?;
    let sent: &[(&str, &[&str])] = &[
        (
            "(select (?x :job/seen ?s))",
            &["(mark:1 :job/seen :done)", "(set:1 :job/seen :open)"],
        ),
        (
            "(select (?x :job/view {:html ?h}))",
            &[
                "(mark:1 :job/view {:html [:p :done]})",
                "(set:1 :job/view {:html [:p :open]})",
            ],
        ),
        ("(select (?x :job/set* {:to ?s}))", &[]),
        ("(select (?r :rule/invalid ?why))", &[]),
        ("(select (?r :rule/warning ?why))", &[]),
    ];
    answers(&mut here, sent).await?;

    peer.branch
        .set_upstream(&here.branch)
        .perform(&peer.operator)
        .await?;
    peer.branch
        .pull(dialog_repository::Download::MinimalRanges)
        .perform(&peer.operator)
        .await?;
    peer.submit(CLAIMS).await?;
    answers(&mut peer, sent).await?;
    peer.submit("(:job/mark! :open)").await?;
    answers(
        &mut peer,
        &[
            (
                "(select (?x :job/seen :open))",
                &["(mark:1 :job/seen :open)", "(set:1 :job/seen :open)"],
            ),
            ("(select (?x :job/mark* ?s))", &[]),
        ],
    )
    .await?;

    for notebook in [&mut here, &mut peer] {
        let said = notebook
            .submit("(select (?c :meta/description ?said))")
            .await?
            .0;
        for description in ["How it stands.", "What was seen."] {
            let found = said.iter().filter(|row| row.contains(description));
            assert_eq!(found.count(), 1, "{description} {said:?}");
        }
        for (text, relation) in [
            ("(select (?x :job/seen :later))", ":job/seen"),
            ("(assert (x:3 :job/state :later))", ":job/state"),
            ("(:job/mark! :later)", ":job/mark!"),
        ] {
            let said = refused(notebook, text).await?;
            assert!(
                said.contains(relation) && said.contains("`:later` is no [:open :done]"),
                "{text}: {said}"
            );
        }
    }
    Ok(())
}

/// A case the claim does not list, stored through another claim of the same
/// relation, answers no read through the claim and is concluded into no claim
/// that does not list it. A claim that lists it reads it.
#[dialog_common::test]
async fn it_concludes_no_case_the_claim_does_not_list() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    notebook.submit(RULES).await?;
    notebook
        .submit(
            "(concept :wide/state :the xyz.job/state :as [:open :done :later])
             (assert (x:4 :wide/state :later)) (assert (x:5 :job/state :open))",
        )
        .await?;
    answers(
        &mut notebook,
        &[
            (
                "(select (?x :wide/state* ?s))",
                &["(x:4 :wide/state* :later)", "(x:5 :wide/state* :open)"],
            ),
            ("(select (?x :job/state* ?s))", &["(x:5 :job/state* :open)"]),
            ("(select (?x :job/seen ?s))", &["(x:5 :job/seen :open)"]),
            (
                "(select (?x :job/view {:html ?h}))",
                &["(x:5 :job/view {:html [:p :open]})"],
            ),
        ],
    )
    .await
}
