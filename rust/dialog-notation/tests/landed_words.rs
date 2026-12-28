//! Documents a branch holds, told to an analyzer at once
//! ([`dialog_notation::landed`]), that write forms of rules about syntax: a
//! form means what the rules on the branch make of it, whichever documents
//! are told and in whatever order.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Result, bail};
use dialog_notation::live::Reader;
use dialog_notation::{Analyzer, Checked, Error, answer, apply, check, landed, told_by};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_repository::Branch;

const CLAIMS: &str = "(concept :task/name :the app.task/name :as text)
(concept :task/note :the app.task/note :as text)
(concept :task/title :the app.task/title :as text)
(concept :task/shown :the app.task/shown :as text)
(concept :task/also :the app.task/also :as text)
(concept :task/other :the app.task/other :as text)
(concept :task/peers :the app.task/peers :as text)";

/// A word for a concept that reads another relation as it is.
const SAME: &str =
    "(rule (deduce (?form :syntax-expansion* `(rule (deduce (?t ?as ?n)) (?t ?of ?n))))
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
    let reads = "(rule (deduce (?t :task/shown ?n)) (?t :task/title ?n))";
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
    lands(&mut author, &branch, &format!("(uninstall {rule})"), &env).await?;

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
    let never = "(concept :task/due :the app.task/due :as text)\n(app/same :task/title :task/name)";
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
    Ok(())
}

/// A concept over what a word made.
const SHOWN: &str = "(rule (deduce (?t :task/shown ?n)) (?t :task/title ?n))";
const USED: &str = "(app/same :task/title :task/name)";

/// An analyzer that reads a view of a page.
fn analyzer() -> Result<Analyzer> {
    Ok(Analyzer::new()?.with_policies(dialog_html::policies()))
}

/// The rule about syntax that has `(app/same ?a ?b)` come to `expansion`.
fn makes(expansion: &str) -> String {
    format!(
        "(deduce {{:when #{{(?f :syntax-form `(app/same ?a ?b))}}
           :assert #{{(?f :syntax-expansion* `{expansion})}}}})"
    )
}

/// A branch where `texts` landed in this order, the rules about syntax among
/// them that `retracted` were withdrawn, and `since`, a peer's, landed.
macro_rules! branch {
    ($env:ident, $branch:ident, $texts:expr, $retracted:expr, $since:expr) => {
        let ($env, peer) = test_session_with_peer().await;
        let $branch = test_repo(&$env, &peer).await;
        let $branch = $branch.branch("main").open().perform(&$env).await?;
        let mut author = analyzer()?;
        for text in $texts {
            lands(&mut author, &$branch, text, &$env).await?;
        }
        for text in $retracted {
            let checked = check(&author, &$branch, text, &$env).await?;
            for step in checked.steps() {
                if let dialog_notation::Step::Syntax(rule) = step {
                    let retract = format!("(uninstall {})", rule.entity());
                    lands(&mut analyzer()?, &$branch, &retract, &$env).await?;
                }
            }
        }
        lands(&mut analyzer()?, &$branch, $since, &$env).await?;
    };
}

/// What was warned of in `checked`.
fn warnings(checked: &Checked) -> Vec<&str> {
    let said = checked.diagnostics().iter();
    let said = said.filter(|said| said.severity() == dialog_notation::Severity::Warning);
    said.map(|said| said.message.as_str()).collect()
}

/// A rule a peer stores of a word, that refuses a form or never ends, takes
/// out of force what the form defined, and the form is refused with the reason
/// whichever documents are told and in whatever order. What reads the relation
/// it concluded stands on the claim of it, and is in force with the rest.
#[dialog_common::test]
async fn it_says_of_a_form_that_a_peer_has_its_word_refuse_it() -> Result<()> {
    for concludes in [
        "(?f :syntax-error* \"no\")",
        "(?f :syntax-expansion* `(app/same ?a (app/same ?a ?b)))",
    ] {
        let peers = format!(
            "(deduce {{:when #{{(?f :syntax-form `(app/same ?a ?b))}} :assert #{{{concludes}}}}})"
        );
        // A word of one rule, and one that makes two concepts by two.
        let more = makes("(rule (deduce (?t :task/also ?n)) (?t ?a ?n))");
        for more in [None, Some(more.as_str())] {
            let texts = [CLAIMS, SAME].into_iter().chain(more).chain([USED, SHOWN]);
            branch!(env, branch, texts, [], &peers);
            for told in [
                &[CLAIMS, SAME, USED, SHOWN][..],
                &[CLAIMS, &peers, USED, SHOWN],
                &[CLAIMS, USED, SHOWN],
            ] {
                for order in orders(told) {
                    let mut opened = analyzer()?;
                    let documents = landed(&mut opened, &branch, &order, &env).await?;
                    for (text, document) in order.iter().zip(&documents) {
                        let refused = refusals(document);
                        let right = match *text {
                            USED if concludes.contains("error") => {
                                matches!(refused[..], [Error::Refused(_)])
                            }
                            USED => matches!(refused[..], [Error::Endless(_)]),
                            _ => refused.is_empty(),
                        };
                        assert!(right, "{concludes}, {order:?}, {text}: {refused:?}");
                    }
                }
            }
        }
    }
    Ok(())
}

/// Where the branch holds the rule of a word no more and another says the word
/// today, a form it takes is in force as today's makes it. A document told
/// that still has the old rule tells what the form was, and what of that it
/// does not define today is warned of at the form: whether today's makes a
/// fact, another concept or another view of it, and where the word had
/// several rules and lost one.
#[dialog_common::test]
async fn it_warns_of_what_a_form_defined_by_a_rule_its_word_had() -> Result<()> {
    let concept = makes("(rule (deduce (?t ?a ?n)) (?t ?b ?n))");
    let also = makes("(rule (deduce (?t :task/also ?n)) (?t ?a ?n))");
    let fact = makes("(assert (t:9 :task/note \"x\"))");
    let view = |tag: &str| makes(&format!("(view/html (?t ?a [:{tag} ?n]) (?t ?b ?n))"));
    let (small, bold) = (view("p"), view("b"));
    let title = "(rule (deduce (?v1 :task/title ?v2)) (?v1 :task/name ?v2))";
    for (rules, lost, since, was) in [
        (vec![&concept], &concept, Some(&fact), title),
        (vec![&concept], &concept, Some(&also), title),
        (vec![&small], &small, Some(&bold), "[:p ?v2]"),
        (vec![&concept], &concept, Some(&small), title),
        (
            vec![&concept, &also],
            &also,
            None,
            "(rule (deduce (?v1 :task/also ?v2)) (?v1 :task/title ?v2))",
        ),
    ] {
        // Of a view its author claims nothing: it infers its claim.
        let unclaimed = CLAIMS.replace("(concept :task/title :the app.task/title :as text)", "");
        assert_ne!(unclaimed, CLAIMS);
        let claims = match *lost == small {
            true => unclaimed.as_str(),
            false => CLAIMS,
        };
        let rules = rules.into_iter().map(String::as_str);
        let texts = [claims].into_iter().chain(rules).chain([USED]);
        let since = since.map_or(FACTS, String::as_str);
        branch!(env, branch, texts, [lost], &format!("{claims}\n{since}"));
        for order in orders(&[claims, lost, USED]) {
            let mut opened = analyzer()?;
            let documents = landed(&mut opened, &branch, &order, &env).await?;
            for (text, document) in order.iter().zip(&documents) {
                let said = warnings(document);
                match *text == USED {
                    true => assert!(
                        matches!(said[..], [said] if said.contains(was) && said.contains(USED)),
                        "{lost}, {since}: {document:?}"
                    ),
                    false => assert!(said.is_empty(), "{said:?}"),
                }
            }
        }
        // By no document told that has the old rule, it cannot be known.
        let mut opened = analyzer()?;
        let documents = landed(&mut opened, &branch, &[claims, USED], &env).await?;
        assert!(warnings(&documents[1]).is_empty());
    }
    Ok(())
}

/// Nothing is warned of where a rule was said anew and makes the same, nor of a
/// form its word's new rule alone takes.
#[dialog_common::test]
async fn it_warns_of_no_form_that_defines_what_it_did() -> Result<()> {
    let more = "(rule (deduce (?form :syntax-expansion*
        `(rule (deduce (?t ?as ?n)) (?t ?of ?n) (?t ?beside _))))
      (?form :syntax-form `(app/same ?as ?of ?beside)))";
    let longer = "(app/same :task/other :task/name :task/note)";
    let again = makes("(rule (deduce (?t ?a ?n)) (?t ?b ?n))");
    branch!(env, branch, [CLAIMS, SAME], [SAME], more);
    let mut later = analyzer()?;
    for text in [CLAIMS, longer] {
        lands(&mut later, &branch, text, &env).await?;
    }
    let told = [CLAIMS, SAME, more, longer];
    for document in landed(&mut analyzer()?, &branch, &told, &env).await? {
        assert!(warnings(&document).is_empty(), "{document:?}");
    }
    branch!(env, branch, [CLAIMS, SAME, USED], [SAME], &again);
    for document in landed(&mut analyzer()?, &branch, &[CLAIMS, SAME, USED], &env).await? {
        assert!(warnings(&document).is_empty(), "{document:?}");
    }
    Ok(())
}

/// The rules of a peer that each make a concept more of a word have no document
/// read once more: whatever their number, it takes as many readings, also
/// where the peer used the word, so that the branch holds rules under the
/// names they conclude, and where another author claims the names my forms
/// conclude and read, so that each is in doubt.
#[dialog_common::test]
async fn it_reads_no_document_more_for_each_rule_of_a_peer() -> Result<()> {
    const FORMS: usize = 6;
    let claim = |name: &str, whose: &str| format!("(concept :{name} :the {whose}.{name} :as text)");
    for (uses, doubted) in [(false, false), (true, false), (false, true), (true, true)] {
        let mut took = Vec::new();
        for rules in [2, 12] {
            let used: Vec<String> = (0..FORMS)
                .map(|at| format!("(app/same :task/title-{at} :task/name)"))
                .collect();
            let titles = (0..FORMS).map(|at| format!("task/title-{at}"));
            let titles: Vec<String> = titles.collect();
            let own: Vec<String> = titles.iter().map(|name| claim(name, "app")).collect();
            let own = format!("{CLAIMS}\n{}", own.join("\n"));
            let peers: Vec<String> = (0..rules)
                .map(|at| {
                    let makes = makes(&format!(
                        "(rule (deduce (?t :task/more-{at} ?n)) (?t ?a ?n))"
                    ));
                    format!("{}\n{makes}", claim(&format!("task/more-{at}"), "app"))
                })
                .collect();
            let texts = || {
                [own.as_str(), SAME]
                    .into_iter()
                    .chain(used.iter().map(String::as_str))
            };
            branch!(env, branch, texts(), [], &peers.join("\n"));
            if uses {
                let mut peer = analyzer()?;
                for text in [CLAIMS, "(app/same :task/peers :task/note)"] {
                    lands(&mut peer, &branch, text, &env).await?;
                }
            }
            let mut told: Vec<&str> = texts().collect();
            let others = titles.iter().map(String::as_str).chain(["task/name"]);
            let others: Vec<String> = others.map(|name| claim(name, "peer")).collect();
            let others = others.join("\n");
            if doubted {
                lands(&mut analyzer()?, &branch, &others, &env).await?;
                told.push(&others);
            }
            let mut opened = analyzer()?;
            told_by();
            let documents = landed(&mut opened, &branch, &told, &env).await?;
            took.push(told_by().readings);
            // The branch holds what each author made, and no more of them.
            for document in &documents[2..2 + FORMS] {
                let refused = refusals(document);
                assert_eq!(refused.len(), rules, "{refused:?}");
                assert!(refused.iter().all(|said| matches!(said, Error::Unheld(..))));
            }
        }
        assert_eq!(took[0], took[1], "uses {uses}, doubted {doubted}");
        assert!(
            took[1] <= 16 * FORMS,
            "uses {uses}, doubted {doubted}: {took:?}"
        );
    }
    Ok(())
}
