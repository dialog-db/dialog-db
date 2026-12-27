//! Documents a branch holds, told to an analyzer at once
//! ([`dialog_notation::landed`]), that write forms of rules about syntax: a
//! form means what the rules on the branch make of it, whichever documents
//! are told and in whatever order.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Result, bail};
use dialog_notation::live::Reader;
use dialog_notation::{Analyzer, Checked, Error, answer, apply, check, landed};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_repository::Branch;

const CLAIMS: &str = "(claim (:task/name text) :app.task/name)
(claim (:task/note text) :app.task/note)";

/// A word for a concept that reads another relation as it is.
const SAME: &str = "(concept (?form :syntax-expansion* `(concept (?t ?as ?n) (?t ?of ?n)))
  (?form :syntax-form `(app/same ?as ?of)))";

const FACTS: &str = r#"(assert (t:1 :task/name "a")) (assert (t:1 :task/note "b"))"#;

fn refusals(checked: &Checked) -> Vec<Error> {
    let refused = checked.refusals();
    refused.filter_map(|said| said.refusal.clone()).collect()
}

/// Lands `text`, written by an author who knows `known`, and says which rules
/// it stored.
async fn lands<E: dialog_notation::apply::Writer>(
    known: &mut Analyzer,
    branch: &Branch,
    text: &str,
    env: &E,
) -> Result<()> {
    let checked = check(known, branch, text, env).await?;
    if let Some(refused) = checked.refusals().next() {
        bail!("{text}: {}", refused.message);
    }
    apply(known, branch, &checked, env).await?;
    Ok(())
}

async fn rows<E: Reader>(
    analyzer: &Analyzer,
    branch: &Branch,
    select: &str,
    env: &E,
) -> Result<Vec<String>> {
    let checked = check(analyzer, branch, select, env).await?;
    if let Some(refused) = checked.refusals().next() {
        bail!("{select}: {}", refused.message);
    }
    let answers = answer(branch, &checked, env).await;
    let mut rows = Vec::new();
    for form in &answers.forms {
        match &form.answered {
            Ok(answered) => rows.extend(answered.iter().map(ToString::to_string)),
            Err(error) => bail!("{error:?}"),
        }
    }
    rows.sort();
    Ok(rows)
}

/// Every order of `texts`.
fn orders<'a>(texts: &[&'a str]) -> Vec<Vec<&'a str>> {
    let Some((first, rest)) = texts.split_first() else {
        return vec![Vec::new()];
    };
    let rest = orders(rest);
    let put = |at: usize| {
        rest.iter().map(move |order| {
            let mut order = order.clone();
            order.insert(at, first);
            order
        })
    };
    (0..texts.len()).flat_map(put).collect()
}

/// A word stands for what the branch's rule makes of it in every document,
/// told before the one that defines it, after it, or without it at all, and
/// what the form made defines is in force for documents to come.
#[dialog_common::test]
async fn it_reads_a_form_by_the_rules_of_the_branch() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let branch = test_repo(&env, &peer).await;
    let branch = branch.branch("main").open().perform(&env).await?;
    let used = "(app/same :task/title :task/name)";
    let reads = "(concept (?t :task/shown ?n) (?t :task/title ?n))";
    let mut author = Analyzer::new()?;
    for text in [CLAIMS, SAME, used, reads, FACTS] {
        lands(&mut author, &branch, text, &env).await?;
    }
    let mut told = orders(&[CLAIMS, SAME, used, reads]);
    told.extend(orders(&[CLAIMS, used, reads]));
    let select = "(select (?t :task/shown ?n))";
    let expected = rows(&author, &branch, select, &env).await?;
    assert_eq!(expected.len(), 1);
    for order in told {
        let mut opened = Analyzer::new()?;
        for (text, document) in order
            .iter()
            .zip(landed(&mut opened, &branch, &order, &env).await?)
        {
            assert!(refusals(&document).is_empty(), "{text}: {document:?}");
        }
        assert_eq!(rows(&opened, &branch, select, &env).await?, expected);
    }
    Ok(())
}

/// A rule about syntax retracted since defines no word for documents to come,
/// and is said to; a form written by it is still found to come to the rule
/// stored for it, whose relation stays in force.
#[dialog_common::test]
async fn it_keeps_what_a_word_retracted_since_made() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let branch = test_repo(&env, &peer).await;
    let branch = branch.branch("main").open().perform(&env).await?;
    let used = "(app/same :task/title :task/name)";
    let mut author = Analyzer::new()?;
    for text in [CLAIMS, SAME, used, FACTS] {
        lands(&mut author, &branch, text, &env).await?;
    }
    let checked = check(&author, &branch, SAME, &env).await?;
    let rule = checked.steps().iter().find_map(|step| match step {
        dialog_notation::Step::Syntax(rule) => Some(rule.entity().clone()),
        _ => None,
    });
    let Some(rule) = rule else {
        bail!("no rule about syntax in {checked:?}");
    };
    lands(&mut author, &branch, &format!("(retract {rule})"), &env).await?;

    for order in orders(&[CLAIMS, SAME, used]) {
        let mut opened = Analyzer::new()?;
        let documents = landed(&mut opened, &branch, &order, &env).await?;
        for (text, document) in order.iter().zip(&documents) {
            let refused = refusals(document);
            match *text == SAME {
                true => assert!(
                    matches!(&refused[..], [Error::Unheld(_, rules)] if *rules == [rule.to_string()]),
                    "{refused:?}"
                ),
                false => assert!(refused.is_empty(), "{text}: {refused:?}"),
            }
        }
        let select = "(select (?t :task/title ?n))";
        assert_eq!(rows(&opened, &branch, select, &env).await?.len(), 1);
        let again = "(app/same :task/other :task/note)";
        let again = check(&opened, &branch, again, &env).await?;
        assert!(again.refusals().next().is_some(), "the word is gone");
    }
    Ok(())
}

/// What one form of a document made of it comes to that the branch does not
/// hold is set aside, said at the form its author wrote.
#[dialog_common::test]
async fn it_says_what_is_set_aside_where_it_was_written() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let branch = test_repo(&env, &peer).await;
    let branch = branch.branch("main").open().perform(&env).await?;
    let mut author = Analyzer::new()?;
    for text in [CLAIMS, SAME] {
        lands(&mut author, &branch, text, &env).await?;
    }
    // Never applied: the branch holds no rule of it.
    let never = "(claim (:task/due text) :app.task/due)\n(app/same :task/title :task/name)";
    let mut opened = Analyzer::new()?;
    let documents = landed(&mut opened, &branch, &[CLAIMS, SAME, never], &env).await?;
    let said: Vec<_> = documents[2].refusals().collect();
    let [said] = said[..] else {
        bail!("{said:?}");
    };
    assert_eq!(
        said.path.first(),
        Some(&dialog_notation::Segment::Item(1)),
        "{said:?}"
    );
    assert!(
        matches!(&said.refusal, Some(Error::Unheld(form, _)) if form == "(app/same :task/title :task/name)"),
        "{said:?}"
    );
    let read = check(&opened, &branch, "(select (?t :task/title ?n))", &env).await?;
    assert!(matches!(&refusals(&read)[..], [Error::Undeclared(_)]));
    Ok(())
}
