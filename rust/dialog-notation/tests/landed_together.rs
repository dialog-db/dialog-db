//! What a branch holds told to an analyzer at once
//! ([`dialog_notation::landed`]): documents of several replicas, none of
//! which knew the others, in whatever order.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::{BTreeMap, BTreeSet};
use std::slice::from_ref;

use anyhow::{Context, Result, bail};
use dialog_corpus::{Changes, Entity, Statement as _, Value};
use dialog_notation::apply::{ApplyError, Writer};
use dialog_notation::compiler::check;
use dialog_notation::live::Reader;
use dialog_notation::store::Read as _;
use dialog_notation::{
    Analyzer, Checked, Error, Meta, Segment, Step, answer, apply, check_on, landed,
};
use dialog_notation::{told_by, try_apart};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_query::attribute::query::all::AttributeQueryAll;
use dialog_query::rule::statement::{RuleFact, derives_attr, on_attr, source_attr};
use dialog_query::{DeductiveRule, Relation, Term};
use dialog_repository::helpers::{Counting, arrive, levels as levels_of};
use dialog_repository::{Branch, CommitError, HeldCaches, RuleError};

const CLAIMS: &str = "(concept :task/name :the app.task/name :as text)
(concept :task/done :the app.task/done :as boolean)
(concept :task/flag :the app.task/flag :as boolean)
(concept :task/one :the app.task/one :as text)
(concept :task/two :the app.task/two :as text)
(concept :task/three :the app.task/three :as text)
(concept :task/four :the app.task/four :as text)
(concept :task/six :the app.task/six :as text)";

/// Two documents that claim one name for attributes of their own, each
/// using it, and two that only use it.
const FIRST: &str = "(concept :task/both :the app.first/both :as text)
(rule (deduce (?t :task/one ?n)) (?t :task/both ?n))";
const SECOND: &str = "(concept :task/both :the app.second/both :as text)
(rule (deduce (?t :task/two ?n)) (?t :task/both ?n))";
const USER_OF_NAME: &str = "(rule (deduce (?t :task/four ?n)) (?t :task/name ?n))";
const USER: &str = "(rule (deduce (?t :task/three ?n)) (?t :task/both ?n))
(rule (deduce (?t :task/four ?n)) (?t :task/name ?n))";
const BOTH: &str = "(rule (deduce (?t :app.task/five ?n)) (?t :task/both ?n))
(rule (deduce (?t :task/six ?n)) (?t :task/name ?n))";

fn refusals(checked: &Checked) -> Vec<Error> {
    checked
        .refusals()
        .filter_map(|refused| refused.refusal.clone())
        .collect()
}

fn taken(checked: Checked) -> Result<Checked> {
    if let Some(refused) = checked.refusals().next() {
        bail!("refused: {}", refused.message);
    }
    Ok(checked)
}

/// Applies `checked`, and says whether it landed: a rule that wraps its own
/// answer again is refused where it is saved, and nothing of its document is
/// written.
async fn lands<E: dialog_notation::apply::Writer>(
    analyzer: &mut Analyzer,
    branch: &Branch,
    checked: &Checked,
    env: &E,
) -> Result<bool> {
    match apply(analyzer, branch, checked, env).await {
        Ok(_) => Ok(true),
        Err(ApplyError::Commit(CommitError::InvalidRule {
            reason: RuleError::Deepens { .. },
            ..
        })) => Ok(false),
        Err(error) => Err(error.into()),
    }
}

/// Lands each of `replicas` on `branch`, the documents of a replica in
/// their order, each replica knowing its own documents alone.
async fn land<E: dialog_notation::apply::Writer>(
    branch: &Branch,
    replicas: &[&[&str]],
    env: &E,
) -> Result<()> {
    for documents in replicas {
        let mut analyzer = Analyzer::new()?;
        for document in *documents {
            let checked = taken(check(&analyzer, document))?;
            apply(&mut analyzer, branch, &checked, env).await?;
        }
    }
    Ok(())
}

async fn rows<E: Reader>(
    analyzer: &Analyzer,
    branch: &Branch,
    select: &str,
    env: &E,
) -> Result<Vec<String>> {
    let checked = taken(check(analyzer, select))?;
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

/// A rule whose author knew that every shop has a note is told as it was
/// written, though another document says since that one may have none. Text
/// written from then on is held to that.
#[dialog_common::test]
async fn it_tells_a_plain_read_of_what_may_have_no_value_since() -> Result<()> {
    const NOTE: &str = "(concept :shop/note :the app.shop/note :as text)
        (concept :shop/shown :the app.shop/shown :as text)";
    const SHOWN: &str = "(rule (deduce (?s :shop/shown ?n)) (?s :shop/note ?n))";
    const MARKED: &str = "(concept :shop/note :the app.shop/note :as (option text))";
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    land(&branch, &[&[NOTE, SHOWN], &[MARKED]], &operator).await?;
    for documents in [[NOTE, SHOWN, MARKED], [MARKED, SHOWN, NOTE]] {
        let mut analyzer = Analyzer::new()?;
        let told = landed(&mut analyzer, &branch, &documents, &operator).await?;
        for checked in &told {
            assert_eq!(refusals(checked), [], "{documents:?}");
        }
        let write = "(assert (shop:market :shop/note \"cash only\"))";
        let checked = taken(check(&analyzer, write))?;
        apply(&mut analyzer, &branch, &checked, &operator).await?;
        let shown = rows(
            &analyzer,
            &branch,
            "(select (?s :shop/shown ?n))",
            &operator,
        )
        .await?;
        assert_eq!(shown, ["(shop:market :shop/shown \"cash only\")"]);
        let read = check(&analyzer, "(select (?s :shop/shown _) (?s :shop/note ?n))");
        assert!(matches!(refusals(&read)[..], [Error::ReadUnmarked(_)]));
    }
    Ok(())
}

/// Forms a peer's claims give two readings each, that the branch holds the
/// rules of both of, are told together: each rule is of one of them. So two
/// claims a peer writes crosswise take none of them out of force, nor what
/// reads them, in whatever order they are told. Where a rule is of no form
/// told, one retracted since, none of them is guessed.
#[dialog_common::test]
async fn it_tells_forms_that_may_come_to_each_others_rules_together() -> Result<()> {
    const FORMS: [(&str, &[&str], &[&str]); 5] = [
        (
            "(concept :n/a :the zz.mine/a :as text) (concept :n/b :the zz.mine/b :as text)
             (concept :u/r :the zz.mine/r :as text) (concept :u/s :the zz.mine/s :as text)",
            &[
                "(rule (deduce (?t :u/r ?p)) (?t :n/a ?p))",
                "(rule (deduce (?t :u/r ?p)) (?t :n/b ?p))",
                "(rule (deduce (?t :u/s ?p)) (?t :u/r ?p))",
            ],
            &[
                "(concept :n/a :the zz.mine/b :as text)",
                "(concept :n/b :the zz.mine/a :as text)",
            ],
        ),
        (
            "(concept :n/a :the zz.mine/a :as text) (concept :n/b :the zz.mine/b :as text)
             (concept :u/r :the zz.mine/r :as text) (concept :u/s :the zz.mine/s :as entity)",
            &[
                "(rule (deduce (?t :u/r* ?p)) (?t :n/a ?p))",
                "(rule (deduce (?t :u/r* ?p)) (?t :n/b ?p))",
                "(rule (deduce (?t :u/s ?t)) (?t :u/r* ?p))",
            ],
            &[
                "(concept :n/a :the zz.mine/b :as text)",
                "(concept :n/b :the zz.mine/a :as text)",
            ],
        ),
        (
            "(concept :n/a :the zz.mine/a :as natural) (concept :n/b :the zz.mine/b :as natural)
             (concept :u/r :the zz.mine/r :as {:m natural}) (concept :u/s :the zz.mine/s :as natural)",
            &[
                "(rule (deduce (?t :u/r {:m ?p})) (?t :n/a ?p))",
                "(rule (deduce (?t :u/r {:m ?p})) (?t :n/b ?p))",
                "(rule (deduce (?t :u/s ?p)) (?t :u/r {:m ?p}))",
            ],
            &[
                "(concept :n/a :the zz.mine/b :as natural)",
                "(concept :n/b :the zz.mine/a :as natural)",
            ],
        ),
        (
            "(concept :n/a :the zz.mine/a :as text) (concept :n/b :the zz.mine/b :as text)
             (concept :n/c :the zz.mine/c :as text)
             (concept :u/r :the zz.mine/r :as text) (concept :u/s :the zz.mine/s :as text)",
            &[
                "(rule (deduce (?t :u/r ?p)) (?t :n/a ?p))",
                "(rule (deduce (?t :u/r ?p)) (?t :n/b ?p))",
                "(rule (deduce (?t :u/r ?p)) (?t :n/c ?p))",
                "(rule (deduce (?t :u/s ?p)) (?t :u/r ?p))",
            ],
            &[
                "(concept :n/a :the zz.mine/b :as text)",
                "(concept :n/b :the zz.mine/c :as text)",
                "(concept :n/c :the zz.mine/a :as text)",
            ],
        ),
        (
            "(concept :n/a :the zz.mine/a :as text) (concept :n/b :the zz.mine/b :as natural)
             (concept :u/r :the zz.mine/r :as any) (concept :u/s :the zz.mine/s :as entity)",
            &[
                "(rule (deduce (?t :u/r ?p)) (?t :n/a ?p))",
                "(rule (deduce (?t :u/r ?p)) (?t :n/b ?p))",
                "(rule (deduce (?t :u/s ?t)) (?t :u/r ?p))",
            ],
            &[
                "(concept :n/a :the zz.mine/b :as natural)",
                "(concept :n/b :the zz.mine/a :as text)",
            ],
        ),
    ];
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let mut wrong = Vec::new();
    for (at, (claims, forms, crosswise)) in FORMS.into_iter().enumerate() {
        for (more, gone) in [(0, false), (9, false), (0, true)] {
            let name = format!("case-{at}-{more}-{gone}");
            let branch = repo.branch(&name).open().perform(&operator).await?;
            let mut mine = vec![claims];
            mine.extend(forms);
            let peers: Vec<String> = crosswise
                .iter()
                .map(ToString::to_string)
                .chain((0..more).map(|at| format!("(concept :n/a :the zz.peer/x{at} :as text)")))
                .collect();
            let peers: Vec<&str> = peers.iter().map(String::as_str).collect();
            land(&branch, &[&mine], &operator).await?;
            for peer in &peers {
                land(&branch, &[&[*peer]], &operator).await?;
            }
            branch.refresh(&operator).await?;
            let mut told = mine.clone();
            if gone {
                told.remove(1);
            }
            told.extend(&peers);
            let orders = match told.len() > 5 {
                false => orders(&told),
                true => {
                    let mut turned = told.clone();
                    (0..told.len())
                        .map(|_| {
                            turned.rotate_left(1);
                            turned.clone()
                        })
                        .chain([told.iter().rev().copied().collect()])
                        .collect()
                }
            };
            for told in orders {
                let mut opened = Analyzer::new()?;
                let documents = landed(&mut opened, &branch, &told, &operator).await?;
                let refused: Vec<String> = documents
                    .iter()
                    .flat_map(|document| document.refusals())
                    .map(|refused| refused.message.clone())
                    .collect();
                if refused.is_empty() == gone {
                    wrong.push(format!("{name}: {refused:?}"));
                    break;
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// Every order of `texts`.
fn orders<'a>(texts: &[&'a str]) -> Vec<Vec<&'a str>> {
    if texts.is_empty() {
        return vec![Vec::new()];
    }
    (0..texts.len())
        .flat_map(|at| {
            let mut rest = texts.to_vec();
            let first = rest.remove(at);
            orders(&rest).into_iter().map(move |mut order| {
                order.insert(0, first);
                order
            })
        })
        .collect()
}

/// Two documents that claim one name are both in force, each reading the
/// name as its own claim says. A form that only uses the name is read by
/// the claim its author knew, which the rule the branch holds tells. Where
/// two authors wrote the form, each knowing another claim, the branch holds
/// both rules: it is set aside naming both attributes, and the rest of its
/// document is in force.
/// The order told in changes none of it, and what a new document that uses
/// the name is told is what an open host tells.
#[dialog_common::test]
async fn it_ends_the_same_in_every_order() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    land(
        &branch,
        &[
            &[CLAIMS, FIRST, BOTH],
            &[
                CLAIMS,
                SECOND,
                USER,
                BOTH,
                r#"(assert (t:1 :task/name "a" :task/both "b"))"#,
            ],
        ],
        &env,
    )
    .await?;
    for order in orders(&[CLAIMS, FIRST, SECOND, USER, BOTH]) {
        let mut analyzer = Analyzer::new()?;
        let documents = landed(&mut analyzer, &branch, &order, &env).await?;
        for (text, document) in order.iter().zip(&documents) {
            let said = refusals(document);
            if *text != BOTH {
                assert!(said.is_empty(), "{order:?}: {said:?}");
                continue;
            }
            assert!(
                matches!(said.as_slice(), [Error::Several(_, claims, _)]
                    if claims.iter().any(|claim| claim.contains(" app.first/both "))
                        && claims.iter().any(|claim| claim.contains(" app.second/both "))),
                "{order:?}: {said:?}"
            );
        }
        for (select, expected) in [
            ("(select (?t :task/one ?n))", vec![]),
            ("(select (?t :task/two ?n))", vec![r#"(t:1 :task/two "b")"#]),
            (
                "(select (?t :task/three ?n))",
                vec![r#"(t:1 :task/three "b")"#],
            ),
            (
                "(select (?t :task/four ?n))",
                vec![r#"(t:1 :task/four "a")"#],
            ),
            ("(select (?t :task/six ?n))", vec![r#"(t:1 :task/six "a")"#]),
        ] {
            assert_eq!(
                rows(&analyzer, &branch, select, &env).await?,
                expected,
                "{order:?}"
            );
        }
        let both = refusals(&check(&analyzer, "(select (?t :task/both ?n))"));
        assert!(
            matches!(both.as_slice(), [Error::Several(_, claims, _)] if claims.len() == 2),
            "{order:?}: {both:?}"
        );
        let aside = refusals(&check(&analyzer, "(select (?t :app.task/five ?n))"));
        assert!(
            matches!(aside.as_slice(), [Error::Undeclared(_)]),
            "{order:?}: {aside:?}"
        );
        // An author who writes a claim knowing the others is refused.
        let third = refusals(&check(
            &analyzer,
            "(concept :task/both :the app.third/both :as text)",
        ));
        assert!(
            matches!(third.as_slice(), [Error::Supplants(..)]),
            "{order:?}: {third:?}"
        );
    }
    Ok(())
}

/// The other clashes of definitions: one attribute claimed as holding one
/// value and as holding many, and one concept given different members.
/// Neither document is refused, in either order, and what each names is
/// read by its own name.
#[dialog_common::test]
async fn it_keeps_definitions_that_clash() -> Result<()> {
    let one = "(concept :a/tag :the app.shared/tag :as text)
(concept :a/x :the app.shared/x :as text)
(concept :app/pair :the app.shared/pair :as {:left text})
(rule (deduce (?t :app/pair* {:left ?x})) (?t :a/x ?x))";
    let other = "(concept :b/tag :the app.shared/tag :as text)
(concept :b/x :the app.shared/x :as text)
(concept :app/pair :the app.shared/pair :as {:right text})
(rule (deduce (?t :app/pair* {:right ?x})) (?t :b/x ?x))";
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    land(
        &branch,
        &[
            &[one, r#"(assert (t:1 :a/x "x"))"#],
            &[
                other,
                r#"(assert (t:1 :b/tag* "p"))
(assert (t:1 :b/tag* "q"))"#,
            ],
        ],
        &env,
    )
    .await?;
    let mut told = Vec::new();
    for order in orders(&[one, other]) {
        let mut analyzer = Analyzer::new()?;
        for document in landed(&mut analyzer, &branch, &order, &env).await? {
            taken(document)?;
        }
        let mut said = Vec::new();
        for select in [
            "(select (?t :a/tag ?n))",
            "(select (?t :b/tag* ?n))",
            "(select (?t :app/pair* {:left ?x}))",
            "(select (?t :app/pair* {:right ?x}))",
            "(select (?t :app/pair* ?x))",
        ] {
            let checked = check(&analyzer, select);
            said.push(match checked.refusals().next() {
                Some(refused) => vec![format!("refused: {}", refused.message)],
                None => rows(&analyzer, &branch, select, &env).await?,
            });
        }
        told.push(said);
    }
    assert_eq!(told[0], told[1]);
    let [one, many, left, right, both] = told[0].as_slice() else {
        bail!("{told:?}");
    };
    assert_eq!(one.len(), 1, "the one value read as one: {one:?}");
    assert_eq!(
        *many,
        [r#"(t:1 :b/tag* "p")"#, r#"(t:1 :b/tag* "q")"#],
        "and every value as many"
    );
    assert_eq!(*left, [r#"(t:1 :app/pair* {:left "x"})"#]);
    assert_eq!(*right, [r#"(t:1 :app/pair* {:right "x"})"#]);
    assert!(
        matches!(&both[..], [said] if said.contains("fits more than one definition")),
        "and the whole names neither: {both:?}"
    );
    Ok(())
}

/// What an earlier form of the same author defines is found whichever is
/// told first, however long the chain: the last of ten documents reads the
/// one before it, and so on.
#[dialog_common::test]
async fn it_follows_a_chain_told_backwards() -> Result<()> {
    let claims = (0..9).map(|at| format!("(concept :chain/c{at} :the app.chain/c{at} :as text)"));
    let claims: Vec<String> = claims.chain([CLAIMS.to_string()]).collect();
    let mut chain = vec![claims.join("\n")];
    chain.push("(rule (deduce (?t :chain/c0 ?n)) (?t :task/name ?n))".into());
    for at in 1..9 {
        chain.push(format!(
            "(rule (deduce (?t :chain/c{at} ?n)) (?t :chain/c{} ?n))",
            at - 1
        ));
    }
    let texts: Vec<&str> = chain.iter().map(String::as_str).collect();
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    land(&branch, &[&texts], &env).await?;
    let backwards: Vec<&str> = texts.iter().rev().copied().collect();
    let mut analyzer = Analyzer::new()?;
    for document in landed(&mut analyzer, &branch, &backwards, &env).await? {
        taken(document)?;
    }
    taken(check(&analyzer, "(select (?t :chain/c8 ?n))"))?;
    Ok(())
}

/// Whether a rule stands is the branch's to say: one uninstalled and written
/// again is in force, and one uninstalled defines nothing, whatever order
/// the texts are told in.
#[dialog_common::test]
async fn it_takes_from_the_branch_which_rules_stand() -> Result<()> {
    let again = "(rule (deduce (?t :app.task/again ?n)) (?t :task/name ?n))";
    let gone = "(rule (deduce (?t :app.task/gone ?n)) (?t :task/name ?n) (?t :task/done true))";
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let mut analyzer = Analyzer::new()?;
    let claims = taken(check(&analyzer, CLAIMS))?;
    apply(&mut analyzer, &branch, &claims, &env).await?;
    let mut retractions = Vec::new();
    for document in [again, gone] {
        let checked = taken(check(&analyzer, document))?;
        let rule = checked
            .steps()
            .iter()
            .find_map(|step| match step {
                Step::Deduce(rule) => Some(rule.this()),
                _ => None,
            })
            .context("the concept's rule")?;
        retractions.push(format!("(uninstall {rule})"));
        land(
            &branch,
            &[&[CLAIMS, document, retractions.last().context("one")?]],
            &env,
        )
        .await?;
    }
    land(&branch, &[&[CLAIMS, again]], &env).await?;
    for order in orders(&[CLAIMS, again, gone, &retractions[0], &retractions[1]]) {
        let mut analyzer = Analyzer::new()?;
        let documents = landed(&mut analyzer, &branch, &order, &env).await?;
        for (text, document) in order.iter().zip(&documents) {
            let said = refusals(document);
            match *text == gone {
                true => assert!(
                    matches!(said.as_slice(), [Error::Unheld(form, rules)]
                        if form == gone && rules.len() == 1),
                    "{order:?}: {said:?}"
                ),
                false => assert!(said.is_empty(), "{order:?}: {said:?}"),
            }
        }
        taken(check(&analyzer, "(select (?t :app.task/again ?n))"))?;
        let refused = refusals(&check(&analyzer, "(select (?t :app.task/gone ?n))"));
        assert!(
            matches!(refused.as_slice(), [Error::Undeclared(_)]),
            "{order:?}: {refused:?}"
        );
    }
    Ok(())
}

/// Documents a later pull brings are told to the analyzer in use, and a
/// clash ends as telling a new analyzer every document at once does: a form
/// in force before the clash is so in both.
#[dialog_common::test]
async fn it_adds_what_a_later_pull_brings() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    land(&branch, &[&[CLAIMS, SECOND, USER], &[CLAIMS, FIRST]], &env).await?;
    let mut analyzer = Analyzer::new()?;
    for texts in [&[USER, SECOND, CLAIMS][..], &[FIRST]] {
        for document in landed(&mut analyzer, &branch, texts, &env).await? {
            taken(document)?;
        }
    }
    let both = refusals(&check(&analyzer, "(select (?t :task/both ?n))"));
    assert!(
        matches!(both.as_slice(), [Error::Several(_, claims, _)] if claims.len() == 2),
        "{both:?}"
    );
    taken(check(&analyzer, "(select (?t :task/three ?n))"))?;

    let mut fresh = Analyzer::new()?;
    landed(&mut fresh, &branch, &[USER, SECOND, CLAIMS, FIRST], &env).await?;
    taken(check(&fresh, "(select (?t :task/three ?n))"))?;
    Ok(())
}

/// `rule` as the release before body format 6 stored it, in format 4.
fn in_format_4(rule: &DeductiveRule) -> Result<Vec<u8>> {
    #[derive(serde::Serialize)]
    struct Envelope {
        format: u64,
        rule: dialog_query::DeductiveRuleDescriptor,
    }
    Ok(serde_ipld_dagcbor::to_vec(&Envelope {
        format: 4,
        rule: rule.descriptor(),
    })?)
}

/// A rule an earlier release stored, in its format and under the identity
/// it gave, answers nothing until the branch is upgraded, so its document
/// defines nothing until then, and the refusal says what to run. After
/// `Branch::upgrade_rules` the same document is in force.
#[dialog_common::test]
async fn it_takes_a_rule_an_earlier_release_stored_once_upgraded() -> Result<()> {
    let concept = "(rule (deduce (?t :app.task/open ?n)) (?t :task/name ?n) (?t :task/done false))";
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let facts = r#"(assert (t:1 :task/name "a" :task/done false))"#;
    land(&branch, &[&[CLAIMS, facts]], &env).await?;
    let compiled = check(&Analyzer::new()?, &format!("{CLAIMS}\n{concept}"));
    let rule = compiled
        .steps()
        .iter()
        .find_map(|step| match step {
            Step::Deduce(rule) => Some((**rule).clone()),
            _ => None,
        })
        .context("the concept's rule")?;
    // As a peer's facts arrive: no application writes a rule's storage.
    let mut stored = Changes::new();
    RuleFact {
        the: source_attr(),
        of: "rule:4NRVchUddVecy2WLPdHgXY87B2b8K8TPgn3BCLQMsJjv".parse()?,
        is: Value::Bytes(in_format_4(&rule)?),
    }
    .assert(&mut stored);
    arrive(&branch, &env, stored).await?;

    let select = "(select (?t :app.task/open ?n))";
    let mut analyzer = Analyzer::new()?;
    let documents = landed(&mut analyzer, &branch, &[CLAIMS, concept], &env).await?;
    let said = refusals(&documents[1]);
    assert!(
        matches!(said.as_slice(), [Error::Unheld(form, rules)]
            if form == concept && *rules == [rule.this().to_string()]),
        "{said:?}"
    );
    assert!(said[0].to_string().contains("Branch::upgrade_rules"));
    let refused = refusals(&check(&analyzer, select));
    assert!(
        matches!(refused.as_slice(), [Error::Undeclared(_)]),
        "{refused:?}"
    );

    let upgraded = branch.upgrade_rules().perform(&env).await?;
    assert_eq!(upgraded.reinstalled.len(), 1, "{upgraded:?}");
    for document in landed(&mut analyzer, &branch, &[CLAIMS, concept], &env).await? {
        taken(document)?;
    }
    assert_eq!(
        rows(&analyzer, &branch, select, &env).await?,
        [r#"(t:1 :app.task/open "a")"#]
    );
    Ok(())
}

/// Which rules stand is asked of the branch for the rules of the documents
/// alone, all together: a replica with nothing cached reads the blocks on
/// the way to them, and none for the other rules of the 400 the branch
/// holds.
#[dialog_common::test]
async fn it_asks_for_the_rules_told_and_no_other() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let concepts: Vec<String> = (0..400)
        .map(|at| format!("(rule (deduce (?t :app.many/c{at} ?n)) (?t :task/name ?n))"))
        .collect();
    land(&branch, &[&[CLAIMS, &concepts.join("\n")]], &env).await?;
    let levels = levels_of(&branch, &env).await? as u64;
    for told in [0, 1, 10, 100] {
        HeldCaches::of(&env).release(&repo.did());
        let branch = repo.branch("main").load().perform(&env).await?;
        let counting = Counting::new(env.clone());
        let text = concepts[..told].join("\n");
        let mut analyzer = Analyzer::new()?;
        for document in landed(&mut analyzer, &branch, &[&text, CLAIMS], &counting).await? {
            taken(document)?;
        }
        // Every rule is asked for at once: as many trips for 100 as for one. Its
        // body and the fact that finds it mostly lie in one leaf, and else in two.
        let (reads, told) = (counting.block_reads(), told as u64);
        assert!(
            (levels * told..=(levels + 1) * told).contains(&reads),
            "{told} told: {reads}"
        );
        let together = counting.peak_block_reads_in_flight() as u64;
        assert!(together >= told, "{told} told: {together}");
    }
    Ok(())
}

/// What an effect is called is asked beside whether its rule stands: the two
/// reads of each of the effects are in flight at once, so no host waits a
/// round more for the names.
#[dialog_common::test]
async fn it_asks_for_the_names_of_effects_beside_their_rules() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let claims = "(concept :task/end :the app.task/end :as {:item entity})
(concept :task/name :the app.task/name :as text) (concept :task/done :the app.task/done :as boolean)";
    let effects: Vec<String> = (0..100)
        .map(|at| {
            format!(
                "(rule (?c :task/end! {{:item ?t}}) @name :app.e/e{at} (?t :task/name \"{at}\")
                 (assert (?t :task/done true)))"
            )
        })
        .collect();
    land(&branch, &[&[claims, &effects.join("\n")]], &env).await?;
    for told in [1, 10, 100] {
        HeldCaches::of(&env).release(&repo.did());
        let branch = repo.branch("main").load().perform(&env).await?;
        let counting = Counting::new(env.clone());
        let text = effects[..told].join("\n");
        let mut analyzer = Analyzer::new()?;
        for document in landed(&mut analyzer, &branch, &[claims, &text], &counting).await? {
            taken(document)?;
        }
        let together = counting.peak_block_reads_in_flight();
        // Of a rule whose facts cross the end of a block, both blocks.
        assert!(
            (2 * told..=3 * told).contains(&together),
            "{told} told: {together}"
        );
    }
    Ok(())
}

/// One document reads a relation whole and another keeps it as a view. Both
/// stand, in every order: the view, so no rule of a peer takes a page from a
/// host that opens the branch again, and the rule, which reads the value the
/// view is stored as.
#[dialog_common::test]
async fn it_keeps_a_view_another_document_reads_as_stored() -> Result<()> {
    let claims = "(concept :task/name :the app.task/name :as text)
(concept :task/flag :the app.task/flag :as boolean)
(concept :task/page :the app.task/page :as {:html any})
(concept :task/one :the app.task/one :as text) (concept :task/two :the app.task/two :as text)";
    let reads = "(rule (deduce (?t :task/flag true)) (?t :task/page ?v))
(rule (deduce (?t :task/one ?n)) (?t :task/name ?n))";
    let view = "(view/html (?t :task/page ?h) (?t :task/name ?n) (?h = [:p ?n]))
(rule (deduce (?t :task/two ?n)) (?t :task/name ?n))";
    let analyzer =
        || -> Result<Analyzer> { Ok(Analyzer::new()?.with_policies(dialog_html::policies())) };
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    for document in [reads, view] {
        let mut apart = analyzer()?;
        for document in [claims, document] {
            let checked = taken(check(&apart, document))?;
            apply(&mut apart, &branch, &checked, &env).await?;
        }
    }
    for order in orders(&[claims, reads, view]) {
        let mut analyzer = analyzer()?;
        let documents = landed(&mut analyzer, &branch, &order, &env).await?;
        for (text, document) in order.iter().zip(&documents) {
            let said = refusals(document);
            assert!(said.is_empty(), "{order:?}: {text}: {said:?}");
        }
        for select in [
            "(select (?t :task/one ?n))",
            "(select (?t :task/two ?n))",
            "(select (?t :task/flag ?f))",
        ] {
            taken(check(&analyzer, select))?;
        }
        let page = taken(check(&analyzer, "(select (?t :task/page ?v))"))?;
        assert!(
            matches!(page.steps(), [Step::Subscribed(_)]),
            "{order:?}: kept as the view: {:?}",
            page.steps()
        );
    }
    Ok(())
}

/// A view written again takes the place of the one before, whose rule is
/// taken back. So in whatever order the two documents are told, the first is
/// set aside, as any rule the branch holds no more, and the page is the
/// second's.
#[dialog_common::test]
async fn it_keeps_the_view_the_branch_holds_of_two_in_any_order() -> Result<()> {
    let claims = "(concept :task/name :the app.task/name :as text)
(concept :task/page :the app.task/page :as {:html any}) (concept :task/one :the app.task/one :as text)";
    let first = "(view/html (?t :task/page [:p ?n]) (?t :task/name ?n))
(rule (deduce (?t :task/one ?n)) (?t :task/name ?n))";
    let second = "(view/html (?t :task/page [:h1 ?n]) (?t :task/name ?n))";
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let mut author = Analyzer::new()?.with_policies(dialog_html::policies());
    let mut meant = Vec::new();
    for text in [claims, first, second] {
        let checked = taken(check(&author, text))?;
        meant = rules(&checked);
        apply(&mut author, &branch, &checked, &env).await?;
    }
    const ASKED: &str = "(select (?t :task/page ?v))";
    let drawn = |analyzer: &Analyzer| -> Result<String> {
        match taken(check(analyzer, ASKED))?.steps() {
            [Step::Subscribed(page)] => Ok(page.shaped.value.to_string()),
            steps => bail!("no view is drawn: {steps:?}"),
        }
    };
    let page = drawn(&author)?;
    assert!(page.contains(":h1"), "{page}");
    for order in orders(&[claims, first, second]) {
        let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
        let documents = landed(&mut analyzer, &branch, &order, &env).await?;
        for (text, document) in order.iter().zip(&documents) {
            let said = refusals(document);
            match *text == first {
                true => assert!(
                    matches!(&said[..], [Error::Unheld(..)]),
                    "{order:?}: {said:?}"
                ),
                false => assert!(said.is_empty(), "{order:?}: {said:?}"),
            }
            if *text == second {
                assert_eq!(rules(document), meant, "{order:?}");
            }
        }
        assert_eq!(drawn(&analyzer)?, page, "{order:?}");
        taken(check(&analyzer, "(select (?t :task/one ?n))"))?;
    }
    Ok(())
}

/// A document checked before a host told what the branch holds is out of
/// date where that defines something, and is not where the branch holds
/// facts alone.
#[dialog_common::test]
async fn it_puts_a_check_out_of_date_by_what_it_tells() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let facts = r#"(assert (task:1 :task/name "Write"))"#;
    land(&branch, &[&[CLAIMS, FIRST, facts]], &env).await?;

    let mut analyzer = Analyzer::new()?;
    analyzer.applied(&taken(check(&analyzer, CLAIMS))?);
    let waiting = taken(check(&analyzer, USER_OF_NAME))?;
    landed(&mut analyzer, &branch, &[facts], &env).await?;
    assert!(analyzer.is_current(&waiting), "facts define nothing");
    landed(&mut analyzer, &branch, &[FIRST], &env).await?;
    assert!(!analyzer.is_current(&waiting), "the branch defines more");
    Ok(())
}

/// A small generator of numbers, the same every run.
struct Dice(u64);

impl Dice {
    fn roll(&mut self, below: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        ((self.0 >> 11) % below as u64) as usize
    }
}

/// `error` with the claims it lists in one order: they are listed as they
/// were told, and not every order told is the one they landed in.
fn listed(mut error: Error) -> Error {
    if let Error::Several(_, claims, _) | Error::Unfitting(_, claims) = &mut error {
        claims.sort();
    }
    error
}

/// What a host is told of each of `asked`: how it is analyzed, or refused.
fn verdicts(analyzer: &Analyzer, asked: &[String]) -> Vec<String> {
    asked
        .iter()
        .map(|text| {
            let checked = check(analyzer, text);
            let analyzed: Vec<_> = checked.analyzed().iter().map(ToString::to_string).collect();
            let refused = refusals(&checked).into_iter();
            let refused: Vec<_> = refused
                .map(|error| format!("{:?}", listed(error)))
                .collect();
            format!("{text}: {analyzed:?} {refused:?}")
        })
        .collect()
}

/// One author's documents, told in either order: what was set aside, and
/// where what a host is told then differs from what the one that stayed open is.
async fn reopened<E: dialog_notation::apply::Writer>(
    branch: &Branch,
    open: &Analyzer,
    texts: &[String],
    asked: &[String],
    env: &E,
) -> Result<Vec<String>> {
    let mut amiss = Vec::new();
    let expected = verdicts(open, asked);
    let forward: Vec<&str> = texts.iter().map(String::as_str).collect();
    let backward: Vec<&str> = forward.iter().rev().copied().collect();
    for order in [forward, backward] {
        let mut analyzer = Analyzer::new()?;
        for document in landed(&mut analyzer, branch, &order, env).await? {
            amiss.extend(
                document
                    .refusals()
                    .map(|said| format!("aside: {}", said.message)),
            );
        }
        let told = verdicts(&analyzer, asked);
        let differ = expected
            .iter()
            .zip(&told)
            .filter(|(one, other)| one != other);
        amiss.extend(differ.map(|(one, other)| format!("open {one}\n  told {other}")));
    }
    Ok(amiss)
}

/// One author's documents, each accepted where it was written, are all in
/// force when the branch is opened again, though a later one claims or
/// defines a name an earlier one read, and a new document is told what the
/// host that stayed open tells it.
#[dialog_common::test]
async fn it_reads_an_authors_documents_as_they_were_written() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    for (at, texts) in [
        &[
            "(concept :k/n :the app.k/n :as integer) (concept :k/u :the app.k/u :as any)",
            "(rule (deduce (?t :k/u ?n)) (?t :k/n ?n))",
            "(concept :k/n :the app.k/n :as text)",
            "(assert (t:1 :k/n 1))",
        ][..],
        &[
            "(concept :k/s :the app.k/s :as text) (concept :k/u :the app.k/u :as any)
             (concept :k/n :the app.k/n :as {:left text})",
            "(rule (deduce (?t :k/n {:left ?n})) (?t :k/s ?n))",
            "(rule (deduce (?t :k/u ?n)) (?t :k/n {:left ?n}))",
            "(concept :k/n :the app.k/n :as text)",
        ],
        // The rule the concept would come to read by the second claim is held
        // too, of the `deduce`.
        &[
            "(concept :k/n :the app.k/n :as text) (concept :k/u :the app.k/u :as any)",
            "(rule (deduce (?t :k/u ?n)) (?t :k/n ?n))",
            "(concept :k/n :the app.k/n :as any)",
            "(rule (deduce (?t :k/u ?n)) (?t :k/n (any ?n)))",
        ],
        &[
            "(concept :k/s :the app.k/s :as text) (concept :k/n :the app.k/n :as any)",
            "(rule (deduce (?t :k/n {:left ?n})) (?t :k/s ?n))",
            "(rule (deduce (?t :k/n ?n)) (?t :k/s ?n))",
        ],
    ]
    .into_iter()
    .enumerate()
    {
        let branch = repo
            .branch(format!("b{at}").as_str())
            .open()
            .perform(&env)
            .await?;
        let mut open = Analyzer::new()?;
        for text in texts {
            // One the author was refused never landed.
            if let Ok(checked) = taken(check(&open, text)) {
                apply(&mut open, &branch, &checked, &env).await?;
            } else {
                bail!("{text} is refused where it is written");
            }
        }
        let texts: Vec<String> = texts.iter().map(ToString::to_string).collect();
        let asked: Vec<String> = [
            "(select (?t :k/u ?n))",
            "(select (?t :k/n ?n))",
            "(select (?t :k/n (text ?n)))",
            "(select (?t :k/n {:left ?n}))",
            "(concept :k/n :the app.other/n :as text)",
        ]
        .map(String::from)
        .to_vec();
        let amiss = reopened(&branch, &open, &texts, &asked, &env).await?;
        assert!(amiss.is_empty(), "{texts:#?}\n{}", amiss.join("\n"));
    }
    Ok(())
}

/// What an author said of a definition is a fact, and on the branch. A peer
/// who claims the relation it was said by for an attribute of their own sets
/// the definition aside in no order, and documents to come read it.
#[dialog_common::test]
async fn it_keeps_a_definition_whatever_a_peer_claims_of_what_is_said_of_it() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let first = "(concept :my/tag :the app.first/tag :as text)
(concept :task/name :the app.task/name :as text)
(concept :task/named :the app.task/named :as text)
(rule (deduce (?t :task/named ?n)) (?t :task/name ?n) @my/tag \"mine\" @name :task/named)";
    let second = "(concept :my/tag :the app.second/tag :as text)";
    land(&branch, &[&[first], &[second]], &env).await?;
    for order in [[first, second], [second, first]] {
        let mut told = Analyzer::new()?;
        for document in landed(&mut told, &branch, &order, &env).await? {
            assert_eq!(refusals(&document), []);
        }
        taken(check(&told, "(select (?t :task/named ?n))"))?;
    }
    Ok(())
}

/// The same of random documents over a few names.
#[dialog_common::test]
async fn it_reads_an_authors_random_documents_as_they_were_written() -> Result<()> {
    const NAMES: [&str; 4] = ["a/x", "a/y", "b/x*", "b/z"];
    const TYPES: [&str; 3] = ["text", "integer", "any"];
    let mut dice = Dice(0x9E37_79B9_7F4A_7C15);
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let asked: Vec<String> = NAMES
        .iter()
        .flat_map(|name| {
            [
                format!("(select (?t :{name} ?n))"),
                format!("(select (?t :{name} (text ?n)))"),
                format!("(select (?t :{name} {{:left ?n}}))"),
                format!("(rule (deduce (?t :q/new ?n)) (?t :{name} ?n))"),
            ]
        })
        .collect();
    let mut amiss = Vec::new();
    let branches = 60;
    for round in 0..branches {
        let branch = repo
            .branch(format!("r{round}").as_str())
            .open()
            .perform(&env)
            .await?;
        let mut open = Analyzer::new()?;
        let mut texts: Vec<String> = Vec::new();
        while texts.len() < 7 {
            let (name, other) = (NAMES[dice.roll(4)], NAMES[dice.roll(4)]);
            let kind = TYPES[dice.roll(3)];
            let text = match dice.roll(8) {
                0..=2 => format!(
                    "(concept :{name} :the app.k/{} :as {kind})",
                    name.replace(['/', '*'], "")
                ),
                3 | 4 => format!("(rule (deduce (?t :{name} ?n)) (?t :{other} ?n))"),
                5 => format!("(rule (deduce (?t :{name} {{:left ?n}})) (?t :{other} ?n))"),
                6 => format!("(rule (deduce (?t :{name} ?n)) (?t :{other} ({kind} ?n)))"),
                _ => format!("(select (?t :{name} ?n))"),
            };
            if let Ok(checked) = taken(check(&open, &text))
                && lands(&mut open, &branch, &checked, &env).await?
            {
                texts.push(text);
            }
        }
        let found = reopened(&branch, &open, &texts, &asked, &env).await?;
        if !found.is_empty() {
            amiss.push(format!("{}\n{}", texts.join("\n"), found.join("\n")));
        }
    }
    assert!(
        amiss.is_empty(),
        "{} of {branches}\n\n{}",
        amiss.len(),
        amiss.join("\n\n")
    );
    Ok(())
}

/// Each link of a chain reads a name its author claimed again later, so
/// each is read by both claims. All are in force, and a replica with nothing
/// cached is asked at once which rules conclude what each link does, and then
/// for those of every link: a link does not wait for the one it reads.
#[dialog_common::test]
async fn it_reads_a_chain_each_link_of_which_fits_two_claims() -> Result<()> {
    const LENGTH: usize = 20;
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let links = (0..LENGTH).map(|at| format!("(concept :x/c{at} :the app.x/c{at} :as text)"));
    let mut texts = vec![links.collect::<Vec<_>>().join("\n")];
    for at in 1..LENGTH {
        texts.push(format!("(concept :y/n{at} :the app.y/n{at} :as integer)"));
        texts.push(format!(
            "(rule (deduce (?t :x/c{at} ?n)) (?t :x/c{} ?n) (?t :y/n{at} ?m))",
            at - 1
        ));
    }
    for at in 1..LENGTH {
        texts.push(format!("(concept :y/n{at} :the app.y/n{at} :as text)"));
    }
    let texts: Vec<&str> = texts.iter().map(String::as_str).collect();
    land(&branch, &[&texts], &env).await?;
    HeldCaches::of(&env).release(&repo.did());
    let branch = repo.branch("main").load().perform(&env).await?;
    let counting = Counting::new(env.clone());
    let mut analyzer = Analyzer::new()?;
    for document in landed(&mut analyzer, &branch, &texts, &counting).await? {
        taken(document)?;
    }
    // Each link landed one rule, whichever claims it may be read by.
    let links = LENGTH - 1;
    let together = counting.peak_block_reads_in_flight();
    assert!(together >= links, "{together} at once, of {links} links");
    // For each link what it derives, its name, and the rule of each claim, of
    // which the branch holds one, each two blocks from the root: a wrong guess
    // costs those and no wait.
    let reads = counting.block_reads();
    assert!(
        reads <= 4 * 2 * links as u64,
        "{reads} blocks for {links} links"
    );
    Ok(())
}

/// A document that claims a name reads it as its own claim says, in the same
/// text and whatever type another replica claims the name with.
#[dialog_common::test]
async fn it_reads_a_name_by_the_claim_beside_it() -> Result<()> {
    let own = "(concept :k/n :the app.k/n :as text) (concept :k/u :the app.k/u :as text)
(rule (deduce (?t :k/u ?n)) (?t :k/n ?n))";
    let other = "(concept :k/n :the app.other/n :as integer)";
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let write = r#"(assert (t:1 :k/n "a"))"#;
    land(&branch, &[&[own, write], &[other]], &env).await?;
    for order in orders(&[own, other, write]) {
        let mut analyzer = Analyzer::new()?;
        for document in landed(&mut analyzer, &branch, &order, &env).await? {
            assert_eq!(refusals(&document), [], "{order:?}");
        }
        assert_eq!(
            rows(&analyzer, &branch, "(select (?t :k/u ?n))", &env).await?,
            [r#"(t:1 :k/u "a")"#],
            "{order:?}"
        );
    }
    Ok(())
}

/// A concept written in several documents, whose name one claims for an
/// attribute after them, stays in force as each wrote it.
#[dialog_common::test]
async fn it_keeps_a_concept_written_again_whose_name_is_claimed_since() -> Result<()> {
    let claim = "(concept :k/n :the app.k/n :as text) (concept :k/u :the app.k/u :as {:left text})";
    let concept = "(rule (deduce (?t :k/u {:left ?n})) (?t :k/n ?n))";
    let again = "(rule (deduce (?t :k/u {:left ?m})) (?t :k/n ?m))";
    let since = "(concept :k/u :the app.k/u :as text)";
    for written in [
        vec![concept],
        vec![concept, concept],
        vec![concept, again, concept],
    ] {
        let (env, peer) = test_session_with_peer().await;
        let repo = test_repo(&env, &peer).await;
        let branch = repo.branch("main").open().perform(&env).await?;
        let mut texts = vec![claim];
        texts.extend(&written);
        texts.push(since);
        land(&branch, &[&texts], &env).await?;
        for order in orders(&texts) {
            let mut analyzer = Analyzer::new()?;
            for (text, document) in order
                .iter()
                .zip(landed(&mut analyzer, &branch, &order, &env).await?)
            {
                assert_eq!(refusals(&document), [], "{text}: {order:?}");
            }
        }
    }
    Ok(())
}

/// A host that opens the branch knows what its effects are called: what the
/// branch says beside what the texts do, as a name may be given since. So
/// `(uninstall …)` with a name in place of an entity is refused with the
/// entities it is for the host that stayed open, and an effect uninstalled is
/// called nothing.
#[dialog_common::test]
async fn it_knows_what_the_effects_of_the_branch_are_called() -> Result<()> {
    let claims = "(concept :task/done :the app.task/done :as boolean)
(concept :task/end :the app.task/end :as {:item entity})";
    let effect = |name: &str, done: bool| {
        format!(
            "(rule (?c :task/end! {{:item ?t}}) @name :app.e/{name} (assert (?t :task/done {done})))"
        )
    };
    let (first, second) = (effect("first", true), effect("second", false));
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let mut open = Analyzer::new()?;
    let mut entities = Vec::new();
    for text in [claims, &first, &second] {
        let checked = taken(check(&open, text))?;
        entities.extend(rules(&checked));
        apply(&mut open, &branch, &checked, &env).await?;
    }
    let [one, two] = &entities[..] else {
        bail!("two effects: {entities:?}");
    };
    // Said of the effect by a peer once it stands, in no text told, and known
    // to who opens the branch since.
    let mut named = Changes::new();
    let since = Meta {
        the: "dialog.meta/name".parse()?,
        of: two.parse()?,
        is: Value::Symbol("app.e/since".parse()?),
    };
    since.assert(&mut named);
    arrive(&branch, &env, named).await?;
    let gone = format!("(uninstall {one})");
    let checked = taken(check(&open, &gone))?;
    apply(&mut open, &branch, &checked, &env).await?;
    for order in orders(&[claims, &first, &second, &gone]) {
        let mut opened = Analyzer::new()?;
        for (text, document) in order
            .iter()
            .zip(landed(&mut opened, &branch, &order, &env).await?)
        {
            let said = refusals(&document);
            match *text == first {
                true => assert!(matches!(&said[..], [Error::Unheld(..)]), "{said:?}"),
                false => assert_eq!(said, [], "{order:?}"),
            }
        }
        for (name, called) in [("first", None), ("second", Some(two)), ("since", Some(two))] {
            let uninstall = format!("(uninstall :app.e/{name})");
            let said = refusals(&check(&opened, &uninstall));
            if name != "since" {
                assert_eq!(said, refusals(&check(&open, &uninstall)), "{order:?}");
            }
            let said = said.iter().map(ToString::to_string).collect::<String>();
            assert!(!said.is_empty() && !said.contains(one.as_str()), "{said}");
            assert_eq!(
                said.contains(two.as_str()),
                called.is_some(),
                "{name}: {said}"
            );
        }
    }
    Ok(())
}

/// A rule of several conclusions is stored as a rule for each, and each stands
/// or not by itself: of one that the branch holds no more, that conclusion is
/// said to be held no more at the form its author wrote, and the other is in
/// force, whatever the order of the documents.
#[dialog_common::test]
async fn it_reads_each_conclusion_of_a_rule_as_the_branch_holds_it() -> Result<()> {
    let claims = "(concept :n/x :the app.n/x :as text)
(concept :n/y :the app.n/y :as text)
(concept :n/z :the app.n/z :as text)";
    let both = "(rule (deduce (?t :n/y ?x)) (?t :n/x ?x) (deduce (?t :n/z ?x)))";
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let mut open = Analyzer::new()?;
    let mut entities = Vec::new();
    for text in [claims, both] {
        let checked = taken(check(&open, text))?;
        entities.extend(rules(&checked));
        apply(&mut open, &branch, &checked, &env).await?;
    }
    assert_eq!(entities.len(), 2, "a rule for each conclusion");
    for order in orders(&[claims, both]) {
        let documents = landed(&mut Analyzer::new()?, &branch, &order, &env).await?;
        for (text, document) in order.iter().zip(&documents) {
            assert_eq!(refusals(document), [], "{order:?}");
            if *text == both {
                assert_eq!(rules(document), entities, "{order:?}");
            }
        }
    }
    let gone = taken(check(&open, &format!("(uninstall {})", entities[0])))?;
    apply(&mut open, &branch, &gone, &env).await?;
    for order in orders(&[claims, both]) {
        let documents = landed(&mut Analyzer::new()?, &branch, &order, &env).await?;
        for (text, document) in order.iter().zip(&documents) {
            let said: Vec<_> = document.refusals().collect();
            if *text != both {
                assert!(said.is_empty(), "{order:?}: {said:?}");
                continue;
            }
            assert_eq!(rules(document), entities[1..], "{order:?}");
            let [said] = said[..] else {
                bail!("one conclusion is held no more: {said:?}");
            };
            assert!(
                matches!(&said.refusal, Some(Error::Unheld(_, rules)) if *rules == entities[..1]),
                "{said:?}"
            );
            assert_eq!(said.path.first(), Some(&Segment::Item(0)), "{said:?}");
        }
    }
    Ok(())
}

/// Documents that one branch holds and a host that opens it once lost, or
/// read as another author's, each shrunk from a random branch: every form of
/// them stands, and comes to the rule its author stored.
#[dialog_common::test]
async fn it_reads_each_form_as_the_rule_its_author_stored() -> Result<()> {
    let programs: [&[&[&str]]; 5] = [
        &[&[
            "(concept :b/x :the app.one/bx :as any)
(rule (deduce (?t :b/x ?n)) (?t :a/x ?n))
(concept :a/x :the app.one/ax :as any)",
            "(concept :a/x :the app.two/ax :as text)",
        ]],
        // An effect whose relation is a concept's since.
        &[&[
            "(concept :a/x :the app.one/ax :as text)",
            "(concept :a/y :the app.one/ay :as any) (concept :b/z :the app.one/bz :as any)",
            "(rule (deduce (?t :b/z ?n)) (?t :a/x ?n))",
            r#"(rule (?t :b/z _) @name :app.e/bz (assert (?t :a/y "e")))"#,
            "(rule (deduce (?t :a/y ?n)) (?t :b/z {:left ?n}))",
        ]],
        &[
            &[
                "(concept :a/y :the app.one/ay :as text) (concept :b/x :the app.one/bx :as any)
(concept :b/z :the app.one/bz :as any)
(rule (deduce (?t :b/x ?n)) (?t :a/y ?n))",
                "(concept :a/y :the app.two/ay :as any)",
                "(rule (deduce (?t :b/z ?n)) (?t :b/x ?n))",
            ],
            &["(concept :b/x :the app.two/bx :as any)"],
        ],
        // A name read by another claim than the one beside it.
        &[&[
            "(concept :b/x :the app.one/bx :as any) (concept :a/x :the app.one/ax :as any)",
            "(concept :b/x :the app.one/bx :as integer)
(rule (deduce (?t :a/x ?n)) (?t :b/x {:left ?n}))",
        ]],
        // Both authors write one form, each over claims of their own.
        &[
            &["(concept :a/x :the app.one/ax :as any) (concept :a/y :the app.one/ay :as any)
(rule (deduce (?t :a/y ?n)) (?t :a/x {:left ?n}))"],
            &[
                "(concept :a/y :the app.two/ay :as text) (concept :a/x :the app.two/ax :as {:left text})
(rule (deduce (?t :a/x {:left ?n})) (?t :a/y ?n))",
                "(rule (deduce (?t :a/y ?n)) (?t :a/x {:left ?n}))",
            ],
        ],
    ];
    let mut wrong = Vec::new();
    for replicas in programs {
        let (env, peer) = test_session_with_peer().await;
        let repo = test_repo(&env, &peer).await;
        let branch = repo.branch("main").open().perform(&env).await?;
        let mut stored: Vec<(&str, Vec<String>)> = Vec::new();
        for documents in replicas {
            let mut analyzer = Analyzer::new()?;
            for document in *documents {
                let checked = taken(check(&analyzer, document))?;
                stored.push((document, rules(&checked)));
                apply(&mut analyzer, &branch, &checked, &env).await?;
            }
        }
        for order in orders(&replicas.concat()) {
            let mut analyzer = Analyzer::new()?;
            let documents = landed(&mut analyzer, &branch, &order, &env).await?;
            for (text, document) in order.iter().zip(&documents) {
                let author = stored.iter().find(|(known, _)| known == text);
                let said = refusals(document);
                if !said.is_empty() || author.map(|(_, of)| of) != Some(&rules(document)) {
                    wrong.push(format!("{text}: {said:?}: {order:?}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
    Ok(())
}

/// A peer claims the names a concept of mine is written with, however many
/// times, of whatever types and beside whatever rules of its own: a host that
/// opens the branch again reads mine as the rule it is stored as, told in
/// either order, and it answers as before.
#[dialog_common::test]
async fn it_keeps_a_form_however_often_a_peer_claims_its_names() -> Result<()> {
    const TYPES: [&str; 3] = ["text", "integer", "boolean"];
    // What I write, what of it is asked, and what a peer does at each step.
    type Peer = fn(&str) -> String;
    let cases: [(&str, &[&str], Peer); 11] = [
        (
            "one name",
            &[
                r#"(concept :k/n :the app.k/n :as text) (concept :k/u :the app.k/u :as text)
(concept :k/v :the app.k/v :as text) (assert (t:1 :k/n "a"))"#,
                "(rule (deduce (?t :k/u ?n)) (?t :k/n ?n))",
            ],
            |_| String::new(),
        ),
        (
            "two names",
            &[
                r#"(concept :k/n :the app.k/n :as text) (concept :k/m :the app.k/m :as text)
(concept :k/u :the app.k/u :as text) (concept :k/v :the app.k/v :as text)
(assert (t:1 :k/n "a")) (assert (t:1 :k/m "a"))"#,
                "(rule (deduce (?t :k/u ?n)) (?t :k/n ?n) (?t :k/m ?n))",
            ],
            |by| format!("(concept :k/m :the {by}/m :as TYPE)"),
        ),
        (
            "the name it concludes",
            &[
                r#"(concept :k/n :the app.k/n :as text) (concept :k/u :the app.k/u :as text)
(concept :k/v :the app.k/v :as text) (assert (t:1 :k/n "a"))"#,
                "(rule (deduce (?t :k/u ?n)) (?t :k/n ?n))",
            ],
            |by| format!("(concept :k/u :the {by}/u :as TYPE)"),
        ),
        (
            "rules that read each",
            &[
                r#"(concept :k/n :the app.k/n :as text) (concept :k/u :the app.k/u :as text)
(concept :k/v :the app.k/v :as text) (assert (t:1 :k/n "a"))"#,
                "(rule (deduce (?t :k/u ?n)) (?t :k/n ?n))",
            ],
            |by| format!("(rule (deduce (?t :{by}/c ?n)) (?t :k/n ?n))"),
        ),
        (
            "concepts of the name it concludes",
            &[
                r#"(concept :k/n :the app.k/n :as text) (concept :k/u :the app.k/u :as text)
(concept :k/v :the app.k/v :as text) (assert (t:1 :k/n "a"))"#,
                "(rule (deduce (?t :k/u ?n)) (?t :k/n ?n))",
            ],
            |by| {
                let own = by.replace('.', "/");
                format!(
                    "(concept :{own} :the {by}/own :as TYPE) (concept :k/u :the {by}/u :as TYPE) (rule (deduce (?t :k/u ?n)) (?t :{own} ?n))"
                )
            },
        ),
        (
            "an entry of a collection",
            &[
                r#"(concept :k/n :the app.k.n :as {text text}) (concept :k/u :the app.k/u :as text) (assert (t:1 :k/n {"a" "a"}))"#,
                r#"(rule (deduce (?t :k/u ?n)) (?t :k/n {"a" ?n}))"#,
            ],
            |_| String::new(),
        ),
        (
            "a chain",
            &[
                r#"(concept :k/n :the app.k/n :as text) (concept :k/u :the app.k/u :as text)
(concept :k/v :the app.k/v :as text) (assert (t:1 :k/n "a"))"#,
                "(rule (deduce (?t :k/v ?n)) (?t :k/n ?n))",
                "(rule (deduce (?t :k/u ?n)) (?t :k/v ?n))",
            ],
            |by| format!("(concept :k/v :the {by}/v :as TYPE)"),
        ),
        (
            "two forms of one document, each by a claim of its own",
            &[
                r#"(concept :k/n :the app.k/n :as text) (concept :k/m :the app.k/m :as text)
(concept :k/u :the app.k/u :as text) (concept :k/v :the app.k/v :as text)
(assert (t:1 :k/n "a")) (assert (t:1 :k/m "a"))"#,
                "(rule (deduce (?t :k/v ?n)) (?t :k/n ?n)) (rule (deduce (?t :k/u ?n)) (?t :k/m ?n))",
            ],
            |by| format!("(concept :k/m :the {by}/m :as TYPE)"),
        ),
        (
            "an effect",
            &[
                r#"(concept :k/n :the app.k/n :as text) (concept :k/u :the app.k/u :as text)
(assert (t:1 :k/u "a"))"#,
                r#"(rule (?t :k/n _) @name :app.e/n (assert (?t :k/u "b")))"#,
            ],
            |by| format!("(concept :k/u :the {by}/u :as TYPE)"),
        ),
        (
            "a record elected by its greatest field",
            &[
                r#"(concept :k/n :the app.k/n :as text) (concept :k/i :the app.k/i :as natural)
(concept :k/u :the app.k/u :as {:top natural :n text})
(concept :k/m :the app.k/m :as text) (concept :k/o :the app.k/o :as text)
(assert (t:1 :k/n "a" :k/i 1 :k/m "b" :k/o "c"))"#,
                "(rule (deduce (?t :k/u {:top (max ?i) :n ?n})) (?t :k/i ?i) (?t :k/n ?n) (?t :k/m _) (?t :k/o _))",
            ],
            |by| {
                format!(
                    "(concept :k/i :the {by}/i :as natural) (concept :k/m :the {by}/m :as TYPE) (concept :k/o :the {by}/o :as TYPE)"
                )
            },
        ),
        (
            "a record elected by its least field, a peer electing under the name too",
            &[
                r#"(concept :k/n :the app.k/n :as text) (concept :k/i :the app.k/i :as natural)
(concept :k/u :the app.k/u :as {:top natural :n text})
(assert (t:1 :k/n "a" :k/i 1))"#,
                "(rule (deduce (?t :k/u {:top (min ?i) :n ?n})) (?t :k/i ?i) (?t :k/n ?n))",
            ],
            |by| {
                let own = by.replace('.', "/");
                format!(
                    "(concept :k/i :the {by}/i :as natural) (concept :{own} :the {by}/own :as natural) \
                     (concept :k/u :the {by}/u :as {{:top natural}}) \
                     (rule (deduce (?t :k/u {{:top (min ?i)}})) (?t :{own} ?i))"
                )
            },
        ),
    ];
    let mut wrong = Vec::new();
    for (case, mine, more) in cases {
        for many in [3, 70] {
            let (env, peer) = test_session_with_peer().await;
            let repo = test_repo(&env, &peer).await;
            let branch = repo.branch("main").open().perform(&env).await?;
            let mut author = Analyzer::new()?;
            let mut stored = Vec::new();
            for text in mine {
                let checked = taken(check(&author, text))?;
                stored.push(rules(&checked));
                apply(&mut author, &branch, &checked, &env).await?;
            }
            let theirs: Vec<String> = (0..many)
                .map(|at| {
                    let by = format!("app.{}{at}", ["a", "x"][at % 2]);
                    let kind = TYPES[at % 3];
                    format!(
                        "(concept :k/n :the {by}/n :as {kind}) {}",
                        more(&by).replace("TYPE", kind)
                    )
                })
                .collect();
            // Each is of a replica that knows no other.
            for text in &theirs {
                land(&branch, &[&[text]], &env).await?;
            }
            for first in [true, false] {
                let theirs = theirs.iter().map(String::as_str);
                let (order, at): (Vec<&str>, usize) = match first {
                    true => (mine.iter().copied().chain(theirs).collect(), 0),
                    false => (theirs.chain(mine.iter().copied()).collect(), many),
                };
                let mut analyzer = Analyzer::new()?;
                let documents = landed(&mut analyzer, &branch, &order, &env).await?;
                for (at, document) in documents.iter().enumerate() {
                    if let Some(refused) = document.refusals().next() {
                        let said: String = refused.message.chars().take(200).collect();
                        wrong.push(format!(
                            "{case}, {many}, first {first}: {}: {said}",
                            order[at]
                        ));
                    }
                }
                let read: Vec<_> = documents[at..at + mine.len()].iter().map(rules).collect();
                if read != stored {
                    wrong.push(format!("{case}, {many}, first {first}: other rules"));
                    continue;
                }
                let found = rows(&analyzer, &branch, "(select (?t :k/u ?n))", &env).await;
                // An effect wrote nothing yet, and a new document that reads a
                // name two documents define is told so.
                let asked = ![
                    "an effect",
                    "the name it concludes",
                    "concepts of the name it concludes",
                    "a record elected by its greatest field",
                    "a record elected by its least field, a peer electing under the name too",
                ]
                .contains(&case);
                if asked && found.as_ref().ok() != Some(&vec![r#"(t:1 :k/u "a")"#.to_string()]) {
                    wrong.push(format!("{case}, {many}, first {first}: {found:?}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
    Ok(())
}

/// The rule a view is stored as says which claims its author knew, also where
/// the view reads the name for the rows of a list, in a rule of its own. So
/// where a peer claims the name, the view stands as its author's and is never
/// read as the peer's, whichever name sorts first. So does a record that
/// counts.
#[dialog_common::test]
async fn it_reads_a_view_by_the_claim_its_author_knew() -> Result<()> {
    const VIEWS: [&str; 3] = [
        "(rule (deduce (?t :v/sum {:sum (count ?p)})) (?t :v/name ?n) (?t :n/a ?p))",
        "(view/html (?t :v/r [:p ?p]) (?t :n/a ?p))",
        "(view/html (?t :v/r [:ul ... (distinct [:li ?p])]) (?t :v/name ?n) (?t :n/a ?p))",
    ];
    const BESIDE: &str = "(concept :v/r :the app.v/r :as {:html any})
(concept :v/sum :the app.v/sum :as {:sum natural})
(concept :v/name :the app.v/name :as text) (concept :v/other :the app.v/other :as text)
(rule (deduce (?t :v/other ?p)) (?t :n/b ?p))";
    let mut wrong = Vec::new();
    for mine in ["zz.mine", "aa.mine"] {
        for (peers, view) in [1, 2, 5]
            .into_iter()
            .flat_map(|at| VIEWS.map(|view| (at, view)))
        {
            for (case, beside) in [
                ("alone", String::new()),
                (
                    "beside its claim",
                    format!("(concept :n/a :the {mine}/a :as text)"),
                ),
                (
                    "beside a concept that reads it",
                    "(concept :v/too :the app.v/too :as text) (rule (deduce (?t :v/too ?p)) (?t :n/a ?p))"
                        .to_string(),
                ),
            ] {
                let (env, peer) = test_session_with_peer().await;
                let repo = test_repo(&env, &peer).await;
                let branch = repo.branch("main").open().perform(&env).await?;
                let form = view;
                let view = format!("{BESIDE} {view} {beside}");
                let claims = format!(
                    "(concept :n/a :the {mine}/a :as text) (concept :n/b :the {mine}/b :as text)"
                );
                let theirs: Vec<String> = (0..peers)
                    .map(|at| {
                        format!("(concept :n/a :the app.p{at}/a :as text) (concept :n/b :the app.p{at}/b :as text)")
                    })
                    .collect();
                let mut author = Analyzer::new()?.with_policies(dialog_html::policies());
                let mut meant = Vec::new();
                for text in [&claims, &view] {
                    let checked = taken(check(&author, text))?;
                    meant = rules(&checked);
                    apply(&mut author, &branch, &checked, &env).await?;
                }
                for text in &theirs {
                    land(&branch, &[&[text]], &env).await?;
                }
                let theirs = || theirs.iter().map(String::as_str);
                let mut before: Vec<&str> = theirs().collect();
                before.extend([claims.as_str(), view.as_str()]);
                let mut after = vec![view.as_str(), claims.as_str()];
                after.extend(theirs());
                for order in [before, after] {
                    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
                    let documents = landed(&mut analyzer, &branch, &order, &env).await?;
                    let at = order.iter().position(|text| *text == view).expect("told");
                    let said: Vec<String> = documents
                        .iter()
                        .flat_map(|document| document.refusals())
                        .map(|said| said.message.clone())
                        .collect();
                    let kept = rules(&documents[at]);
                    if !said.is_empty() || kept != meant || meant.len() < 2 {
                        wrong.push(format!(
                            "{mine}, {peers}, {case}, {form}: {kept:?} of {meant:?}, {said:?}"
                        ));
                    }
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
    Ok(())
}

/// Over three names that nine documents claim there are more readings than are
/// tried. A form whose rule reads the names is told by it, and stands. One that
/// counts what it reads, or shows it in the rows of a list, reads them in a rule
/// beside its own, which says nothing of the names: it is set aside with the
/// claims they fit, and nothing of it is read as another rule, unless its own
/// document claims the names.
#[dialog_common::test]
async fn it_sets_aside_what_has_more_readings_than_it_tries() -> Result<()> {
    const READS: &str = "(?t :n/a ?a) (?t :n/b ?b) (?t :n/c ?c)";
    let names = |by: &str| {
        let claims =
            ["a", "b", "c"].map(|name| format!("(concept :n/{name} :the {by}/{name} :as text)"));
        claims.join(" ")
    };
    let mut wrong = Vec::new();
    for mine in ["zz.mine", "aa.mine"] {
        for (case, form, stands) in [
            (
                "concept",
                "(rule (deduce (?t :o/r {:a ?a :b ?b :c ?c})) READS)",
                true,
            ),
            (
                "effect",
                "(rule (?t :n/a ?a) @name :app.e/one READS (assert (?t :n/d true)))",
                true,
            ),
            ("view", "(view/html (?t :v/r [:p ?a ?b ?c]) READS)", true),
            (
                "view of a list",
                "(view/html (?t :v/r [:ul ... (distinct [:li ?a ?b ?c])]) (?t :v/n _) READS)",
                false,
            ),
            (
                "view of a list beside its claims",
                "CLAIMS (view/html (?t :v/r [:ul ... (distinct [:li ?a ?b ?c])]) (?t :v/n _) READS)",
                true,
            ),
            (
                "count",
                "(rule (deduce (?t :o/r {:sum (count ?a) :b ?b})) READS)",
                false,
            ),
            (
                "view beside its claims",
                "CLAIMS (view/html (?t :v/r [:p ?a ?b ?c]) READS)",
                true,
            ),
            (
                "count beside its claims",
                "CLAIMS (rule (deduce (?t :o/r {:sum (count ?a) :b ?b})) READS)",
                true,
            ),
        ] {
            let (env, peer) = test_session_with_peer().await;
            let repo = test_repo(&env, &peer).await;
            let branch = repo.branch("main").open().perform(&env).await?;
            let claims = format!(
                "{} (concept :n/d :the app.n/d :as boolean) (concept :v/r :the app.v/r :as {{:html any}}) \
                 (concept :v/n :the app.v/n :as text) \
                 (concept :o/r :the app.o/r :as {})",
                names(mine),
                match form.contains("count") {
                    true => "{:sum natural :b text}",
                    false => "{:a text :b text :c text}",
                }
            );
            let form = form.replace("READS", READS).replace("CLAIMS", &names(mine));
            let mut author = Analyzer::new()?.with_policies(dialog_html::policies());
            let mut meant = Vec::new();
            for text in [&claims, &form] {
                let checked = taken(check(&author, text))?;
                meant = rules(&checked);
                apply(&mut author, &branch, &checked, &env).await?;
            }
            let theirs: Vec<String> = (0..8).map(|at| names(&format!("app.p{at}"))).collect();
            for text in &theirs {
                land(&branch, &[&[text]], &env).await?;
            }
            let mut told = vec![form.as_str(), claims.as_str()];
            told.extend(theirs.iter().map(String::as_str));
            let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
            let documents = landed(&mut analyzer, &branch, &told, &env).await?;
            let said = refusals(&documents[0]);
            let kept = rules(&documents[0]);
            let right = match stands {
                true => said.is_empty() && kept == meant && !meant.is_empty(),
                false => {
                    kept.is_empty()
                        && documents[0].steps().is_empty()
                        && !said.is_empty()
                        && said.iter().all(|said| matches!(said, Error::Several(..)))
                }
            };
            if !right
                || documents[1..]
                    .iter()
                    .any(|other| !refusals(other).is_empty())
            {
                wrong.push(format!("{case}, {mine}: {kept:?} of {meant:?}, {said:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
    Ok(())
}

/// How many levels the tree has whose nodes `fetched` are, each after the one
/// that names it.
#[cfg(not(target_arch = "wasm32"))]
fn levels(fetched: &[std::sync::Arc<Vec<u8>>]) -> Result<usize> {
    use dialog_corpus::tree::CorpusNode;
    use dialog_search_tree::NodeBody;

    let mut levels = BTreeMap::new();
    let mut most = 0;
    for block in fetched {
        let node = CorpusNode::try_from(dialog_common::Buffer::from(block.as_ref().clone()))?;
        let level = levels.get(node.hash()).copied().unwrap_or(1);
        most = most.max(level);
        if let NodeBody::Index(index) = node.body() {
            for at in 0..index.len() {
                levels.insert(index.hash_at(at)?.clone(), level + 1);
            }
        }
    }
    Ok(most)
}

/// A branch opened over a remote, with nothing of the tree here but its hash:
/// a name that a peer claims too takes no round trip more than none does,
/// whatever kind of form writes it, for all the kinds together and along a
/// chain of concepts, as the rules a form may have come to are guessed and
/// asked for beside the rest. Of a name with more claims than are guessed by,
/// seventy here, the index is waited for: it takes one round more, of a trip
/// for each level of the tree at most.
///
/// A form in the primitive form names no claim, so one claim a peer writes of
/// its relation leaves it in doubt, and it waits no longer either.
///
/// A form the branch holds no rule of is guessed in vain, and waits no longer
/// for that.
///
/// Each opening takes one trip for each level of its tree, the leaves among
/// them, also where the facts of a rule lie across the end of a block. How
/// tall a tree is, is by the identities of the authors and the names of the
/// relations, so several are read, whose relations are named apart.
///
/// Each is measured beside the same documents without the peer's, on the same
/// tree, by a replica of its own.
///
/// Where the claims are told no name is looked up. Told without them the names are,
/// and beside them the rules stored as come of these forms, so an opening waits
/// no longer. One of a rule stored without its form, saved in Rust say or by a
/// release before, is asked for once the claims are read: one trip more, or two
/// where a name has more claims than are guessed by.
///
/// Native alone, as the remote is a directory. In a browser the same code
/// asks, and `it_keeps_a_form_however_often_a_peer_claims_its_names` reads
/// such forms there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_waits_for_no_form_in_doubt_that_few_claim() -> Result<()> {
    use dialog_credentials::Credential;
    use dialog_effects::credential::prelude::*;
    use dialog_effects::storage::{Directory, Location};
    use dialog_peer::helpers::unique_name;
    use dialog_remote_fs::{FsAddress, simulation};
    use dialog_repository::helpers::Order;
    use dialog_repository::{Download, RepositoryExt as _, SiteAddress, contact};
    use dialog_storage::provider::FileSystem;
    use dialog_storage::resource::Resource as _;

    // No other test counts the requests of this one as its own.
    let _uncounted = simulation::uncounted().await;
    const NAMES: &str = "(concept :k/n :the BY/n :as text) (concept :k/i :the BY/i :as natural) \
                         (concept :k/end :the BY/end :as {:item entity})";
    const TREES: usize = 3;
    const GONE: &str = "a concept of no rule";
    const PRIMITIVE: &str = "primitive forms";
    const MINE: [(&str, &str); 7] = [
        (GONE, "(rule (deduce (?t :app.o/gone ?n)) (?t :k/n ?n))"),
        ("concept", "(rule (deduce (?t :app.o/c ?n)) (?t :k/n ?n))"),
        (
            "elected record",
            "(rule (deduce (?t :app.o/m {:top (max ?i)})) (?t :k/i ?i))",
        ),
        (
            "effect on a command",
            r#"(rule (?c :k/end! {:item ?t}) @name :app.e/one (?t :k/n "a") (assert (?t :k/d true)))"#,
        ),
        (
            "effect on a fact",
            "(rule (?t :k/n _) @name :app.e/two (assert (?t :k/d true)))",
        ),
        (
            "chain",
            "(rule (deduce (?t :app.o/x ?n)) (?t :k/n ?n)) (rule (deduce (?t :app.o/y ?n)) (?t :app.o/x ?n))
             (rule (deduce (?t :app.o/z ?n)) (?t :app.o/y ?n))",
        ),
        // No peer claims the name these read, and one claims the relation they
        // write, so that claim alone is in doubt, however many peers there are.
        // The first is in no doubt, and is asked for in the first round.
        (
            PRIMITIVE,
            "(rule (deduce (?t :app.o/p ?d)) (?t :k/d ?d))
             (deduce {:when #{(?t :k/d _)} :assert #{(:memory claim-one {:the :app.a0/n :of ?t :is 7})}})
             (deduce {:when #{(?t :k/d ?d)} :assert #{(:memory claim-one {:the :app.a0/n :of ?t :is ?d})}})",
        ),
    ];
    let every: Vec<&str> = MINE[1..].iter().map(|(_, text)| *text).collect();
    let every = every.join("\n");
    let mut wrong = Vec::new();
    for (case, mine) in MINE.into_iter().chain([("every kind", every.as_str())]) {
        let trees = (0..TREES).flat_map(|more| [1, 7, 70].map(|peers| (peers, more, true)));
        // Of every kind also where no rule says which form it came of.
        let formless = [1, 7, 70].map(|peers| (peers, 0, false));
        let formless = formless.into_iter().filter(|_| case == "every kind");
        for (peers, more, formed) in trees.chain(formless) {
            // An entry ends a block by what it is, so a rule that always came to
            // one entity would meet the end of one on every tree or on none.
            let mine = ["c", "m", "p", "x", "y", "z", "gone"].iter().fold(
                mine.to_string(),
                |mine, name| {
                    mine.replace(&format!(":app.o/{name} "), &format!(":app.o/{name}{more} "))
                },
            );
            let mine = mine.as_str();
            let (owner, profile) = test_session_with_peer().await;
            let (_, vault) = test_session_with_peer().await;
            let source = profile.space(unique_name("source")).create();
            let source = source.perform(&owner).await?;
            let location = Location::new(Directory::Temp, unique_name("remote"));
            let site = FileSystem::open(&location).await?;
            let key = source.did().credential().key("self");
            let key = key.save(Credential::Signer(source.credential().clone()));
            key.perform(&site).await?;
            let address = SiteAddress::Fs(FsAddress::new(location));
            let main = source.branch("main").open().perform(&owner).await?;
            let known = contact(vault.did()).add_address(address.clone());
            known.name("origin").perform(&owner).await?;
            let origin = contact(vault.did()).connect().repository(source.did());
            let origin = origin.open().perform(&owner).await?;
            let served = origin.branch("main").open().perform(&owner).await?;
            main.set_upstream(served).perform(&owner).await?;

            let claims = format!(
                "{} (concept :k/d :the app.k/d :as boolean)",
                NAMES.replace("BY", "app.k")
            );
            match case {
                GONE => land(&main, &[&[&claims]], &owner).await?,
                _ => land(&main, &[&[&claims, mine]], &owner).await?,
            };
            // Enough beside it for a tree of more than one level.
            let beside: Vec<String> = (0..400)
                .map(|at| format!("(rule (deduce (?t :app.o/beside{at} ?n)) (?t :o/n ?n))"))
                .collect();
            let beside = format!(
                "(concept :o/n :the app.o/n :as text)\n{}",
                beside.join("\n")
            );
            land(&main, &[&[&beside]], &owner).await?;
            let theirs: Vec<String> = (0..peers)
                .map(|at| NAMES.replace("BY", &format!("app.{}{at}", ["a", "x"][at % 2])))
                .collect();
            for text in &theirs {
                land(&main, &[&[text]], &owner).await?;
            }
            if !formed {
                forget_forms(&main, &owner).await?;
            }
            main.push().perform(&owner).await?;

            let mut taken = Vec::new();
            let mut height = 0;
            let mut untold = Vec::new();
            let ways = [(false, false), (false, true), (true, false), (true, true)];
            let ways = ways.map(|(ahead, doubted)| (ahead, doubted, true));
            // Told without the claims, on one tree of each.
            let without = [false, true].map(|ahead| (ahead, false, false));
            let without = without.into_iter().filter(|_| more == 0);
            for (ahead, doubted, claimed) in ways.into_iter().chain(without) {
                let (operator, mine_too) = test_session_with_peer().await;
                let grant = source.access().claim(&source).delegate(mine_too.did());
                let grant = grant.perform(&owner).await?;
                mine_too.access().save(grant).perform(&operator).await?;
                let replica = mine_too.space(unique_name("replica")).open();
                let replica = replica.perform(&operator).await?;
                let known = contact(vault.did()).add_address(address.clone());
                known.name("origin").perform(&operator).await?;
                let origin = contact(vault.did()).connect().repository(source.did());
                let origin = origin.open().perform(&operator).await?;
                let served = origin.branch("main").open().perform(&operator).await?;
                let branch = replica.branch("main").open().perform(&operator).await?;
                branch.set_upstream(served).perform(&operator).await?;
                let pull = branch.pull(Download::MinimalRanges);
                pull.perform(&operator).await?;

                let counting = match ahead {
                    true => Counting::new(operator.clone()),
                    false => Counting::new(operator.clone()).on_demand().await,
                };
                let mut told = vec![mine];
                if claimed {
                    told.insert(0, claims.as_str());
                }
                if doubted {
                    told.extend(theirs.iter().map(String::as_str));
                }
                let mut analyzer = Analyzer::new()?;
                let _ = told_by();
                let reading = landed(&mut analyzer, &branch, &told, &counting);
                let (documents, rounds) = counting.rounds(Order::Together, reading).await;
                let documents = documents?;
                let looked_up = told_by().looked_up;
                // A primitive form names no claim, and its relation is looked up.
                if ![PRIMITIVE, "every kind"].contains(&case) && (looked_up == 0) != claimed {
                    wrong.push(format!(
                        "{case}, {peers}, claims told {claimed}: {looked_up} names looked up"
                    ));
                }
                let said: Vec<_> = documents.iter().flat_map(refusals).collect();
                let right = match case {
                    GONE => matches!(said.as_slice(), [Error::Unheld(..) | Error::Several(..)]),
                    _ => said.is_empty(),
                };
                if !right {
                    wrong.push(format!("{case}, {peers}: {said:?}"));
                }
                match claimed {
                    true => taken.push(rounds.len()),
                    false => untold.push(rounds.len()),
                }
                height = height.max(levels(&counting.fetched())?);
            }
            let right = taken.chunks(2).all(|taken| match (peers, taken) {
                (70, [none, doubted]) if ![GONE, PRIMITIVE].contains(&case) => {
                    *none == height && none < doubted && *doubted <= 2 * none
                }
                (_, taken) => taken == [height, height],
            });
            // None more, but where the form holds no rule, or the claims of its
            // names are more than are guessed by; and one more of a rule stored
            // without its form.
            let crowded = match (peers, case) {
                (_, GONE) => 1,
                (_, PRIMITIVE) => 0,
                (70, _) => 2,
                (7, "effect on a command" | "every kind") => 1,
                _ => 0,
            };
            let most = height + crowded + usize::from(!formed);
            if !right || untold.iter().any(|trips| *trips > most) {
                wrong.push(format!(
                    "{case}, {peers} peers: {taken:?} and untold {untold:?} trips of {height} levels"
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
    Ok(())
}

/// The facts of `the` that `branch` holds.
async fn stored<E: Reader>(branch: &Branch, env: &E, the: &str) -> Result<Vec<(Entity, Value)>> {
    let facts = AttributeQueryAll::new(
        Term::from(the.parse::<Relation>()?),
        Term::var("of"),
        Term::var("is"),
        Term::var("cause"),
    );
    let facts = branch.read(facts, &[], env).await?.rows.into_iter();
    Ok(facts
        .map(|fact| (fact.of.clone(), fact.is.clone()))
        .collect())
}

/// Take what says which form each rule of `branch` came of, as of rules saved in
/// Rust or by a release before.
async fn forget_forms<E: Writer>(branch: &Branch, env: &E) -> Result<()> {
    let mut forms = Vec::new();
    for (of, is) in stored(branch, env, FORM).await? {
        let the = FORM.parse()?;
        forms.push(RuleFact { the, of, is });
    }
    let forget = branch.transact(|transaction| {
        let gone = (forms.iter().cloned()).fold(transaction, |gone, form| gone.retract(form));
        async move { Ok::<_, CommitError>(gone) }
    });
    forget.perform(env).await?;
    branch.refresh(env).await?;
    assert!(stored(branch, env, FORM).await?.is_empty());
    Ok(())
}

/// The rules `checked` stores, each by its entity.
fn rules(checked: &Checked) -> Vec<String> {
    let steps = checked.steps().iter();
    let mut rules: Vec<String> = steps
        .filter_map(|step| match step {
            Step::Deduce(rule) => Some(rule.this().to_string()),
            Step::Induce(rule) => Some(rule.this().to_string()),
            Step::Shaped(shaped) => shaped.rule().map(|rule| rule.this().to_string()),
            _ => None,
        })
        .collect();
    rules.sort();
    rules
}

/// Two authors, each knowing its own documents alone, claim the same names
/// for attributes and types of their own, and write concepts and effects over
/// them. What they wrote is in force as they wrote it, told in any order.
/// Of a thousand documents about one, of two forms over names claimed in
/// several ways, is set aside with its reason. None is read as another rule
/// than its author stored without a word.
#[dialog_common::test]
async fn it_reads_two_authors_random_documents_as_they_were_written() -> Result<()> {
    const NAMES: [&str; 4] = ["a/x", "a/y", "b/x", "b/z"];
    let mut dice = Dice(0x9E37_79B9_7F4A_7C15);
    // What a check refuses is left out, so what was taken is counted.
    let mut taken = [(" :the ", 0), ("@name", 0), ("(deduce", 0)];
    let mut wrong = Vec::new();
    let mut aside = Vec::new();
    for _ in 0..100 {
        let (env, peer) = test_session_with_peer().await;
        let repo = test_repo(&env, &peer).await;
        let branch = repo.branch("main").open().perform(&env).await?;
        let mut authors = [Analyzer::new()?, Analyzer::new()?];
        let mut stored: Vec<(String, Vec<String>)> = Vec::new();
        let mut written: BTreeMap<String, usize> = BTreeMap::new();
        for step in 0..12 + dice.roll(6) {
            let who = step % 2;
            let mut forms = Vec::new();
            for _ in 0..1 + dice.roll(2) {
                let (name, read) = (NAMES[dice.roll(4)], NAMES[dice.roll(4)]);
                let own = name.replace('/', "");
                // An author claims a few names first: one unknown to it is
                // refused.
                let kind = if step < 4 { 0 } else { dice.roll(6) };
                let form = match kind {
                    0 => {
                        let kind = ["text", "any", "integer"][dice.roll(3)];
                        format!(
                            "(concept :{name} :the app.{}/{own} :as {kind})",
                            ["one", "two"][who]
                        )
                    }
                    1 | 2 => format!(
                        r#"(rule (?t :{read} _) @name :app.e/{own} (assert (?t :{name} "e")))"#
                    ),
                    _ => {
                        let mut value = || ["?n", "?n", "{:left ?n}"][dice.roll(3)];
                        format!(
                            "(rule (deduce (?t :{name} {})) (?t :{read} {}))",
                            value(),
                            value()
                        )
                    }
                };
                forms.push(form);
            }
            // One form that both wrote, each over claims of its own, comes to
            // two rules, and nothing says which of them is whose.
            let shared = forms
                .iter()
                .any(|form| written.get(form).is_some_and(|by| *by != who));
            if shared {
                continue;
            }
            let text = forms.join("\n");
            let checked = check(&authors[who], &text);
            let again = stored.iter().any(|(known, _)| *known == text);
            if again || checked.refusals().next().is_some() {
                continue;
            }
            if !lands(&mut authors[who], &branch, &checked, &env).await? {
                continue;
            }
            for (form, count) in &mut taken {
                *count += text.matches(*form).count();
            }
            written.extend(forms.into_iter().map(|form| (form, who)));
            stored.push((text, rules(&checked)));
        }
        for at in (1..stored.len()).rev() {
            stored.swap(at, dice.roll(at + 1));
        }
        let texts: Vec<&str> = stored.iter().map(|(text, _)| text.as_str()).collect();
        let documents = landed(&mut Analyzer::new()?, &branch, &texts, &env).await?;
        for ((text, of), document) in stored.iter().zip(&documents) {
            let said = refusals(document);
            if !said.is_empty() {
                aside.push(format!("{text}: {said:?}: {texts:?}"));
            } else if *of != rules(document) {
                wrong.push(format!("{text}: {texts:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
    assert!(aside.len() <= 1, "{aside:#?}");
    let [(_, claims), (_, effects), (_, rules)] = taken;
    assert!(claims > 30 && effects > 30 && rules > 30, "{taken:?}");
    Ok(())
}

/// My claims and concepts, `mine` of each, all concepts of one relation, and
/// what a peer wrote: each of my names claimed for `theirs` attributes more,
/// my own others first.
fn claimed_over(mine: usize, theirs: usize) -> (Vec<String>, Vec<String>) {
    let attributes = mine.max(theirs + 1);
    let own = (0..mine).flat_map(|at| {
        [
            format!("(concept :n/a{at} :the zz.mine/a{at} :as text)"),
            format!("(rule (deduce (?t :u/r ?p)) (?t :n/a{at} ?p))"),
        ]
    });
    let peer = (0..mine).flat_map(|at| {
        (1..=theirs).map(move |by| {
            let other = (at + by) % attributes;
            format!("(concept :n/a{at} :the zz.mine/a{other} :as text)")
        })
    });
    let concluded = "(concept :u/r :the zz.mine/r :as text)".to_string();
    ([concluded].into_iter().chain(own).collect(), peer.collect())
}

/// Each of a peer's claims of my names over attributes my own rules stand on
/// is one more way to read each concept, and each way is a rule the branch
/// holds. It takes a reading or two for a document and one for a claim, and
/// none of all documents for each, and every form of mine is in force.
#[dialog_common::test]
async fn it_reads_once_for_each_claim_a_peer_writes_over_my_attributes() -> Result<()> {
    let mut readings = Vec::new();
    for theirs in [15, 30] {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let (own, peer) = claimed_over(16, theirs);
        let own: Vec<&str> = own.iter().map(String::as_str).collect();
        land(&branch, &[&own], &operator).await?;
        let peer = peer.iter().map(String::as_str);
        let texts: Vec<&str> = own.iter().copied().chain(peer).collect();
        told_by();
        let documents = landed(&mut Analyzer::new()?, &branch, &texts, &operator).await?;
        let told = told_by();
        for (text, document) in texts.iter().zip(&documents) {
            assert_eq!(refusals(document), [], "{text}");
        }
        // Each document once, each concept by each claim of its name that a
        // rule stands on, and a few more times for each concept.
        let most = texts.len() + 16 * 16 + 16 * 6;
        assert!(told.readings <= most, "{theirs}: {told:?}, over {most}");
        assert!(told.shared >= 200, "{theirs}: {told:?}");
        readings.push(told.readings);
    }
    assert!(readings[1] <= readings[0] + 16 * 15 + 16, "{readings:?}");
    Ok(())
}

/// Where the branch holds what several readings of a document come to, most
/// of them are told from one that was tried. Trying each by reading every
/// document again tells the same: what is in force, what is said of each
/// document, and how what is written next is read.
#[dialog_common::test]
async fn it_tells_a_meaning_from_another_as_by_trying_it() -> Result<()> {
    const HEADS: [&str; 5] = [
        "(?t :u/r ?p)",
        "(?t :u/r ?p)",
        "(?t :u/r ?p)",
        "(?t :u/s ?p)",
        "(?t :u/r {:left ?p})",
    ];
    const ASKED: [&str; 4] = [
        "(select (?t :u/r ?p))",
        "(select (?t :u/s ?p))",
        r#"(assert (t:1 :u/r "a"))"#,
        "(rule (deduce (?t :w/w ?p)) (?t :u/r ?p))",
    ];
    let mut dice = Dice(0x9E37_79B9_7F4A_7C15);
    let (mut shared, mut differing) = (0, Vec::new());
    for _ in 0..60 {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let mine = 4 + dice.roll(3);
        let concluded = ["u/r", "u/s", "u/t", "w/w"]
            .map(|name| format!("(concept :{name} :the zz.out/{} :as any)", &name[2..]));
        let mut own = vec![concluded.join("\n")];
        for at in 0..mine {
            let kind = ["text", "integer"][dice.roll(8) / 7];
            own.push(format!("(concept :n/a{at} :the zz.mine/a{at} :as {kind})"));
            let mut concept = format!("(rule (deduce {}) (?t :n/a{at} ?p))", HEADS[dice.roll(5)]);
            if dice.roll(6) == 0 {
                concept += "\n(rule (deduce (?t :zz.mine/out ?p)) (?t :u/r ?p))";
            }
            if dice.roll(6) == 0 {
                concept += &format!("\n(rule (deduce (?t :u/t ?p)) (?t :n/a{at} ?p) (?t :u/s _))");
            }
            own.push(concept);
        }
        // What a check refuses is left out.
        let mut author = Analyzer::new()?;
        let mut texts: Vec<String> = Vec::new();
        for text in own {
            let checked = check(&author, &text);
            if checked.refusals().next().is_none()
                && lands(&mut author, &branch, &checked, &operator).await?
            {
                texts.push(text);
            }
        }
        for at in 0..mine {
            for _ in 0..2 + dice.roll(4) {
                let kind = ["text", "text", "text", "text", "integer", "any"][dice.roll(6)];
                let other = dice.roll(mine);
                texts.push(format!(
                    "(concept :n/a{at} :the zz.mine/a{other} :as {kind})"
                ));
            }
        }
        for at in (1..texts.len()).rev() {
            texts.swap(at, dice.roll(at + 1));
        }
        let texts: Vec<&str> = texts.iter().map(String::as_str).collect();
        let mut told = Vec::new();
        for apart in [false, true] {
            told_by();
            try_apart(apart);
            let mut analyzer = Analyzer::new()?;
            let documents = landed(&mut analyzer, &branch, &texts, &operator).await?;
            try_apart(false);
            let took = told_by();
            assert!(!apart || took.shared == 0, "{took:?}");
            shared += took.shared;
            let said: Vec<_> = documents
                .iter()
                .map(|document| (rules(document), refusals(document)))
                .collect();
            let asked = ASKED.map(String::from);
            told.push((said, verdicts(&analyzer, &asked)));
        }
        if told[0] != told[1] {
            differing.push(format!("{texts:?}: {told:#?}"));
        }
    }
    assert!(differing.is_empty(), "{}", differing.join("\n"));
    assert!(shared > 60, "{shared}");
    Ok(())
}

/// A rule tells which attribute a name was claimed for, and not of which
/// type. Where a peer claims mine with another type, and claims the name for
/// an attribute that a rule beside it stands on, my form is still read as the
/// rule it is stored as, and never as the other.
#[dialog_common::test]
async fn it_reads_a_form_by_the_type_its_author_claimed() -> Result<()> {
    let claims = "(concept :n/a :the zz.mine/a :as integer) (concept :n/b :the zz.mine/b :as text)
(concept :u/r :the zz.mine/r :as any)";
    let mine = [
        claims,
        "(rule (deduce (?t :u/r ?p)) (?t :n/a ?p))",
        "(rule (deduce (?t :u/r ?p)) (?t :n/b ?p))",
    ];
    let theirs = "(concept :n/a :the zz.mine/a :as text)";
    let other = "(concept :n/a :the zz.mine/b :as text)";
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let mut author = Analyzer::new()?;
    let mut stored = BTreeMap::new();
    for text in mine {
        let checked = taken(check(&author, text))?;
        stored.insert(text, rules(&checked));
        apply(&mut author, &branch, &checked, &env).await?;
    }
    land(&branch, &[&[theirs], &[other]], &env).await?;
    for order in orders(&[mine[0], mine[1], mine[2], theirs, other]) {
        let documents = landed(&mut Analyzer::new()?, &branch, &order, &env).await?;
        for (text, document) in order.iter().zip(&documents) {
            assert_eq!(refusals(document), [], "{text}: {order:?}");
            let meant = stored.get(text).cloned().unwrap_or_default();
            assert_eq!(rules(document), meant, "{text}: {order:?}");
        }
    }
    Ok(())
}

/// A claim gives a relation two names, `:a/x` for its last value and `:a/x*`
/// for every one, whichever it was written with. So two documents that claim
/// the two under one attribute claim one relation, and neither refuses the
/// other or a use of either name. Under attributes of their own they are two
/// claims of one name, which one author is refused ([`Error::Supplants`]) and
/// a peer is not: both documents are in force, each form read by the claim its
/// author knew, and a new use of the name is told of both.
#[dialog_common::test]
async fn it_reads_the_two_names_of_a_relation_as_one() -> Result<()> {
    let mine = "(concept :a/x :the app.one/x :as text) (concept :u/r :the app.one/r :as text)";
    let last = "(rule (deduce (?t :u/r ?p)) (?t :a/x ?p))";
    let every = "(rule (deduce (?t :u/s* ?p)) (?t :a/x* ?p))";
    for (attribute, one) in [("app.one/x", true), ("app.two/x", false)] {
        let theirs = format!(
            "(concept :a/x :the {attribute} :as text) (concept :u/s :the app.two/s :as text)"
        );
        let (env, peer) = test_session_with_peer().await;
        let repo = test_repo(&env, &peer).await;
        let branch = repo.branch("main").open().perform(&env).await?;
        let mut stored = BTreeMap::new();
        for (claims, form) in [(mine, last), (&theirs, every)] {
            let mut author = Analyzer::new()?;
            for text in [claims, form] {
                let checked = taken(check(&author, text))?;
                stored.insert(text, rules(&checked));
                apply(&mut author, &branch, &checked, &env).await?;
            }
        }
        for order in orders(&[mine, last, &theirs, every]) {
            let mut analyzer = Analyzer::new()?;
            let documents = landed(&mut analyzer, &branch, &order, &env).await?;
            for (text, document) in order.iter().zip(&documents) {
                assert_eq!(refusals(document), [], "{text}: {order:?}");
                assert_eq!(&rules(document), &stored[text], "{text}: {order:?}");
            }
            for select in ["(select (?t :a/x ?p))", "(select (?t :a/x* ?p))"] {
                let said = refusals(&check(&analyzer, select));
                let right = match one {
                    true => said.is_empty(),
                    false => {
                        matches!(&said[..], [Error::Several(_, claims, _)] if claims.len() == 2)
                    }
                };
                assert!(right, "{select}: {said:?}: {order:?}");
            }
            // One author who knows the first is refused the second.
            let mut knowing = Analyzer::new()?;
            knowing.applied(&taken(check(&knowing, mine))?);
            let said = refusals(&check(&knowing, &theirs));
            assert_eq!(
                matches!(&said[..], [Error::Supplants(..)]),
                !one,
                "{said:?}"
            );
        }
    }
    Ok(())
}

/// How a form of many names uses the one at a place, the claims its author
/// writes, and the form.
struct Shape {
    says: &'static str,
    /// The type my claim gives each name.
    mine: &'static str,
    /// What the claim of what is concluded says.
    out: &'static str,
    form: fn(&[String]) -> String,
}

/// Each of `facts`, by its place, between spaces.
fn each(names: &[String], fact: impl Fn(usize, &str) -> String) -> String {
    let facts = names.iter().enumerate().map(|(at, name)| fact(at, name));
    facts.collect::<Vec<_>>().join(" ")
}

const SHAPES: [Shape; 16] = [
    Shape {
        says: "a rule, one value bound",
        mine: "text",
        out: "zz.m/out :as text",
        form: |names| {
            let reads = each(names, |at, name| match at {
                0 => format!("(?t :{name} ?n)"),
                _ => format!("(?t :{name} _)"),
            });
            format!("(rule (deduce (?t :m/out ?n)) {reads})")
        },
    },
    Shape {
        says: "a rule, each value bound",
        mine: "text",
        out: "zz.m/out :as text",
        form: |names| {
            let reads = each(names, |at, name| format!("(?t :{name} ?n{at})"));
            format!("(rule (deduce (?t :m/out ?n0)) {reads})")
        },
    },
    Shape {
        says: "one value of all",
        mine: "text",
        out: "zz.m/out :as text",
        form: |names| {
            let reads = each(names, |_, name| format!("(?t :{name} ?n)"));
            format!("(rule (deduce (?t :m/out ?n)) {reads})")
        },
    },
    Shape {
        says: "a number, read as what it is concluded into",
        mine: "any",
        out: "zz.m/out :as integer",
        form: |names| {
            let reads = each(names, |_, name| format!("(?t :{name} ?n)"));
            format!("(rule (deduce (?t :m/out ?n)) {reads})")
        },
    },
    Shape {
        says: "numbers compared",
        mine: "natural",
        out: "zz.m/out :as natural",
        form: |names| {
            let reads = each(names, |at, name| {
                format!("(?t :{name} ?n{at}) (?n{at} > {at})")
            });
            format!("(rule (deduce (?t :m/out ?n0)) {reads})")
        },
    },
    Shape {
        says: "written values",
        mine: "natural",
        out: "zz.m/out :as boolean",
        form: |names| {
            let reads = each(names, |at, name| format!("(?t :{name} {at})"));
            format!("(rule (deduce (?t :m/out true)) {reads})")
        },
    },
    Shape {
        says: "what is not there",
        mine: "text",
        out: "zz.m/out :as boolean",
        form: |names| {
            let reads = each(names, |at, name| format!("(unless (?t :{name} \"{at}\"))"));
            format!("(rule (deduce (?t :m/out true)) (?t :m/is _) {reads})")
        },
    },
    Shape {
        says: "members of records",
        mine: "{:x text}",
        out: "zz.m/out :as text",
        form: |names| {
            let reads = each(names, |at, name| format!("(?t :{name} {{:x ?n{at}}})"));
            format!("(rule (deduce (?t :m/out ?n0)) {reads})")
        },
    },
    Shape {
        says: "an effect that reads",
        mine: "text",
        out: "zz.m/out :as text",
        form: |names| {
            let reads = each(&names[1..], |at, name| format!("(?t :{name} ?n{at})"));
            let on = &names[0];
            format!("(rule (?t :{on} ?n) @name :app.e/one {reads} (assert (?t :m/out ?n)))")
        },
    },
    Shape {
        says: "an effect that writes",
        mine: "natural",
        out: "zz.m/out :as text",
        form: |names| {
            let writes = each(names, |at, name| format!("(assert (?t :{name} {at}))"));
            format!("(rule (?t :m/out _) @name :app.e/one {writes})")
        },
    },
    Shape {
        says: "an entry of a collection",
        mine: "text",
        out: "zz.m.out :as {text text}",
        form: |names| {
            let reads = each(names, |at, name| format!("(?t :{name} ?n{at})"));
            format!("(rule (deduce (?t :m/out {{?n0 ?n1}})) {reads})")
        },
    },
    Shape {
        says: "a named entry of a collection",
        mine: "text",
        out: "zz.m.out :as {text text}",
        form: |names| {
            let reads = each(names, |at, name| format!("(?t :{name} ?n{at})"));
            format!("(rule (deduce (?t :m/out {{\"mine\" ?n0}})) {reads})")
        },
    },
    Shape {
        says: "a deduce",
        mine: "text",
        out: "zz.m/out :as text",
        form: |names| {
            let reads = each(names, |at, name| format!("(?t :{name} ?n{at})"));
            format!("(deduce {{:when #{{{reads}}} :assert #{{(?t :m/out ?n0)}}}})")
        },
    },
    Shape {
        says: "an induce",
        mine: "text",
        out: "zz.m/out :as text",
        form: |names| {
            let reads = each(names, |at, name| format!("(?t :{name} ?n{at})"));
            format!("(induce {{:when #{{{reads}}} :assert #{{(?t :m/out ?n0)}}}})")
        },
    },
    Shape {
        says: "a deduce of two",
        mine: "text",
        out: "zz.m/out :as text",
        form: |names| {
            let reads = each(&names[1..], |at, name| format!("(?t :{name} ?n{at})"));
            format!(
                "(deduce {{:when #{{{reads}}} :assert #{{(?t :m/out ?n1) (?t :{} ?n1)}}}})",
                names[0]
            )
        },
    },
    Shape {
        says: "an induce of two",
        mine: "text",
        out: "zz.m/out :as text",
        form: |names| {
            let reads = each(&names[1..], |at, name| format!("(?t :{name} ?n{at})"));
            format!(
                "(induce {{:when #{{{reads}}} :assert #{{(?t :m/out ?n1) (?t :{} ?n1)}}}})",
                names[0]
            )
        },
    },
];

/// Names of mine that a peer claims once more each, or a few times, take no form
/// of mine out of force, however many names it writes: which claim I knew is
/// told of each name by itself, by the body of the rule the form came to, and
/// not of all of them in every combination. So the readings grow evenly with
/// the names. Whether the peer claims them with other types, or over each
/// other's attributes with the very type I claimed.
#[dialog_common::test]
async fn it_tells_the_claim_of_each_of_many_names_by_itself() -> Result<()> {
    type Peer = fn(usize, usize, &str) -> Vec<String>;
    let peers: [(&str, Peer); 5] = [
        ("any", |at, _, _| {
            vec![format!("(concept :m/a{at} :the zz.m/a{at} :as any)")]
        }),
        ("ten types", |at, _, _| {
            let ten = "any text integer natural8 float boolean entity keyword integer16 bytes";
            ten.split(' ')
                .map(|kind| format!("(concept :m/a{at} :the zz.m/a{at} :as {kind})"))
                .collect()
        }),
        ("the next one's attribute", |at, many, mine| {
            let next = (at + 1) % many;
            vec![format!("(concept :m/a{at} :the zz.m/a{next} :as {mine})")]
        }),
        ("the first one's attribute", |at, _, _| {
            vec![format!("(concept :m/a{at} :the zz.m/a0 :as any)")]
        }),
        ("every attribute of mine", |at, many, mine| {
            let others = (0..many).filter(|other| *other != at);
            let others = others.map(|to| format!("(concept :m/a{at} :the zz.m/a{to} :as {mine})"));
            others.take(12).collect()
        }),
    ];
    let mut wrong = Vec::new();
    for shape in &SHAPES {
        for (peer, theirs) in &peers {
            let mut took = Vec::new();
            for many in [3, 9, 40] {
                let names: Vec<String> = (0..many).map(|at| format!("m/a{at}")).collect();
                let Shape { mine, out, .. } = shape;
                let claims = each(&names, |at, name| {
                    format!("(concept :{name} :the zz.m/a{at} :as {mine})")
                });
                let claims = format!(
                    "{claims} (concept :m/out :the {out}) \
                     (concept :m/is :the zz.m/is :as text)"
                );
                let form = (shape.form)(&names);
                let (env, profile) = test_session_with_peer().await;
                let repo = test_repo(&env, &profile).await;
                let branch = repo.branch("main").open().perform(&env).await?;
                let mut author = Analyzer::new()?;
                let mut meant = Vec::new();
                for text in [&claims, &form] {
                    let checked = taken(check(&author, text))?;
                    meant = rules(&checked);
                    apply(&mut author, &branch, &checked, &env).await?;
                }
                assert!(!meant.is_empty(), "{}", shape.says);
                // Each by a peer of its own, as one claims a name once.
                let theirs: Vec<Vec<String>> = (0..many).map(|at| theirs(at, many, mine)).collect();
                let most = theirs.iter().map(Vec::len).max().unwrap_or_default();
                let theirs: Vec<String> = (0..most)
                    .map(|nth| {
                        let one = theirs.iter().filter_map(|claims| claims.get(nth));
                        one.cloned().collect::<Vec<_>>().join(" ")
                    })
                    .collect();
                for text in &theirs {
                    land(&branch, &[&[text]], &env).await?;
                }
                let mut texts = vec![claims.as_str(), form.as_str()];
                texts.extend(theirs.iter().map(String::as_str));
                for backwards in [false, true] {
                    if backwards && many == 40 {
                        break;
                    }
                    if backwards {
                        texts.reverse();
                    }
                    told_by();
                    let mut analyzer = Analyzer::new()?;
                    let documents = landed(&mut analyzer, &branch, &texts, &env).await?;
                    let readings = told_by().readings;
                    let at = texts.iter().position(|text| *text == form);
                    let document = &documents[at.context("the form is told")?];
                    let said = refusals(document);
                    if !said.is_empty() || rules(document) != meant {
                        wrong.push(format!(
                            "{}, {peer}, {many} names, backwards {backwards}: {} refused",
                            shape.says,
                            said.len()
                        ));
                    }
                    took.push(readings);
                }
            }
            // For each name more a few readings, and not twice as many.
            assert!(
                took[4] <= took[2] + 31 * 16,
                "{}, {peer}: {took:?} readings",
                shape.says
            );
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
    Ok(())
}

/// Two of my names may be of one attribute, and what a peer stores beside the
/// body of my rule, or as the body of its own, may not decode. A form of many
/// names a peer claims once more is told by the body that is my rule's own.
#[dialog_common::test]
async fn it_tells_the_claims_by_the_own_body_of_the_rule() -> Result<()> {
    let names: Vec<String> = (0..10).map(|at| format!("m/a{at}")).collect();
    // The first two are of one attribute, of a type each.
    let mine = each(&names, |at, name| match at {
        0 => format!("(concept :{name} :the zz.m/a1 :as any)"),
        _ => format!("(concept :{name} :the zz.m/a{at} :as text)"),
    });
    let mine = format!("{mine} (concept :m/out :the zz.m/out :as text)");
    let theirs = each(&names, |at, name| match at {
        0 => format!("(concept :{name} :the zz.m/a1 :as text)"),
        _ => format!("(concept :{name} :the zz.m/a{at} :as any)"),
    });
    let reads = each(&names, |at, name| format!("(?t :{name} ?n{at})"));
    let form = format!("(rule (deduce (?t :m/out ?n1)) {reads})");
    for junk in [false, true] {
        let (env, peer) = test_session_with_peer().await;
        let repo = test_repo(&env, &peer).await;
        let branch = repo.branch("main").open().perform(&env).await?;
        let mut author = Analyzer::new()?;
        let mut meant = Vec::new();
        for text in [&mine, &form] {
            let checked = taken(check(&author, text))?;
            meant = rules(&checked);
            apply(&mut author, &branch, &checked, &env).await?;
        }
        land(&branch, &[&[&theirs]], &env).await?;
        if junk {
            // As a peer's facts arrive, none of them checked: beside my body,
            // and as a rule of the peer's own over the same attributes.
            let on = derives_attr();
            let other = "rule:4NRVchUddVecy2WLPdHgXY87B2b8K8TPgn3BCLQMsJjv";
            let mut stored = Changes::new();
            for of in [meant[0].as_str(), other] {
                RuleFact {
                    the: source_attr(),
                    of: of.parse()?,
                    is: Value::Bytes(vec![0xff, 0, 7]),
                }
                .assert(&mut stored);
            }
            RuleFact {
                the: on,
                of: other.parse()?,
                is: Value::Entity("on:zz.m/out".parse()?),
            }
            .assert(&mut stored);
            arrive(&branch, &env, stored).await?;
        }
        for texts in [[&mine, &form, &theirs], [&theirs, &form, &mine]] {
            let texts = texts.map(String::as_str);
            let documents = landed(&mut Analyzer::new()?, &branch, &texts, &env).await?;
            assert_eq!(refusals(&documents[1]), [], "junk {junk}: {texts:?}");
            assert_eq!(rules(&documents[1]), meant, "junk {junk}: {texts:?}");
        }
    }
    Ok(())
}

/// A document may use a name it does not claim, where the branch holds a claim
/// of it. The form is in force where the document that claims the name is told
/// as well, in either order. Told alone it is set aside with the reason, as the
/// claims the branch holds are not looked up.
#[dialog_common::test]
async fn it_reads_a_name_that_no_document_told_claims_as_the_branch_does() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let claims = "(concept :m/in :the zz.m/in :as text) (concept :m/out :the zz.m/out :as text)";
    let form = "(rule (deduce (?t :m/out ?n)) (?t :m/in ?n))";
    let mut author = Analyzer::new()?;
    let checked = taken(check(&author, claims))?;
    apply(&mut author, &branch, &checked, &env).await?;
    let late = Analyzer::new()?;
    let checked = taken(dialog_notation::check_on(&late, &branch, form, &env).await?)?;
    let meant = rules(&checked);
    apply(&mut late.clone(), &branch, &checked, &env).await?;
    for texts in [[claims, form], [form, claims]] {
        let documents = landed(&mut Analyzer::new()?, &branch, &texts, &env).await?;
        let at = usize::from(texts[1] == form);
        assert_eq!(refusals(&documents[at]), [], "{texts:?}");
        assert_eq!(rules(&documents[at]), meant, "{texts:?}");
    }
    // The claim the branch holds is read, and is not the analyzer's: a check
    // that looks nothing up does not know the name.
    let mut late = Analyzer::new()?;
    let alone = landed(&mut late, &branch, &[form], &env).await?;
    assert_eq!(refusals(&alone[0]), []);
    assert_eq!(rules(&alone[0]), meant);
    let again = check(&late, "(rule (deduce (?t :m/in ?n)) (?t :m/out ?n))");
    assert!(
        matches!(
            refusals(&again).as_slice(),
            [Error::ClaimlessConcept(..), ..]
        ),
        "{again:?}"
    );
    Ok(())
}

/// A document written when a claim took any name, `:t/Todo`, stays on the
/// branch. Told to [`landed`], its claim is set aside under that document, with
/// the name and what is wrong with it. What the branch stores of it answers,
/// and every other document is in force, in every order, and one that claims
/// the attribute by a name a claim takes reads its facts.
#[dialog_common::test]
async fn it_sets_aside_a_claim_whose_name_is_no_longer_taken_and_reads_the_rest() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    // The name is no part of what is stored, so the text with a name that is
    // taken stores what the old one did.
    let old = "(concept :t/Todo :the zz.t/todo :as text) (concept :t/done :the zz.t/done :as text)
               (rule (deduce (?t :t/done ?n)) (?t :t/Todo ?n)) (assert (t:1 :t/Todo \"one\"))";
    let renamed = old.replace(":t/Todo", ":t/todo");
    let other = "(concept :o/in :the zz.o/in :as text) (concept :o/out :the zz.o/out :as text)
                 (rule (deduce (?t :o/out ?n)) (?t :o/in ?n)) (assert (o:1 :o/in \"two\"))";
    let anew = "(concept :n/todo :the zz.t/todo :as text) (concept :n/out :the zz.n/out :as text)
                (rule (deduce (?t :n/out ?n)) (?t :n/todo ?n))";
    let mut meant = Vec::new();
    for text in [renamed.as_str(), other, anew] {
        let mut author = Analyzer::new()?;
        let checked = taken(check(&author, text))?;
        meant.push(rules(&checked));
        apply(&mut author, &branch, &checked, &env).await?;
    }
    for texts in orders(&[old, other, anew]) {
        let mut analyzer = Analyzer::new()?;
        let documents = landed(&mut analyzer, &branch, &texts, &env).await?;
        for (text, document) in texts.iter().zip(&documents) {
            let said = refusals(document);
            if *text == old {
                assert!(
                    said.iter()
                        .any(|said| matches!(said, Error::Unspelled(name, _) if name == ":t/Todo")),
                    "{said:?}"
                );
            } else {
                assert_eq!(said, [], "{texts:?}");
                let at = 1 + usize::from(*text == anew);
                assert_eq!(rules(document), meant[at], "{texts:?}");
            }
        }
        for (query, answer) in [
            ("(select (?t :o/out ?n))", "two"),
            ("(select (?t :n/out ?n))", "one"),
        ] {
            let found = rows(&analyzer, &branch, query, &env).await?;
            assert!(format!("{found:?}").contains(answer), "{query}: {found:?}");
        }
    }
    Ok(())
}

/// What a peer stores of rules over my attributes and claims of my names are
/// not multiplied: each rule is tried by the few ways that fit it best,
/// however many claims a name has.
#[dialog_common::test]
async fn it_reads_no_rule_of_a_peer_once_for_each_claim() -> Result<()> {
    const RULES: usize = 12;
    let names: Vec<String> = (0..4).map(|at| format!("m/a{at}")).collect();
    let mine = each(&names, |at, name| {
        format!("(concept :{name} :the zz.m/a{at} :as text)")
    });
    let mine = format!("{mine} (concept :m/out :the zz.m/out :as text)");
    let reads = each(&names, |at, name| format!("(?t :{name} ?n{at})"));
    let form = format!("(rule (deduce (?t :m/out ?n0)) {reads})");
    let kinds = "any integer natural8 float boolean entity keyword integer16 bytes natural16";
    let mut took = Vec::new();
    for claims in [1, 10] {
        let (env, peer) = test_session_with_peer().await;
        let repo = test_repo(&env, &peer).await;
        let branch = repo.branch("main").open().perform(&env).await?;
        let mut author = Analyzer::new()?;
        let mut meant = Vec::new();
        for text in [&mine, &form] {
            let checked = taken(check(&author, text))?;
            meant = rules(&checked);
            apply(&mut author, &branch, &checked, &env).await?;
        }
        // Rules that conclude what mine does, of documents no one is told.
        for at in 0..RULES {
            let mut author = Analyzer::new()?;
            let rule = format!("{mine} (rule (deduce (?t :m/out ?n0)) {reads} (?n1 < \"{at}\"))");
            let checked = taken(check(&author, &rule))?;
            apply(&mut author, &branch, &checked, &env).await?;
        }
        let theirs: Vec<String> = kinds
            .split(' ')
            .take(claims)
            .map(|kind| {
                each(&names, |at, name| {
                    format!("(concept :{name} :the zz.m/a{at} :as {kind})")
                })
            })
            .collect();
        for text in &theirs {
            land(&branch, &[&[text]], &env).await?;
        }
        let mut texts = vec![mine.as_str(), &form];
        texts.extend(theirs.iter().map(String::as_str));
        told_by();
        let documents = landed(&mut Analyzer::new()?, &branch, &texts, &env).await?;
        took.push(told_by().readings);
        assert_eq!(refusals(&documents[1]), [], "{claims} claims");
        assert_eq!(rules(&documents[1]), meant, "{claims} claims");
    }
    // Ten times the claims, and no reading more for each rule and claim.
    assert!(
        took[1] <= took[0] + 10 * names.len() * 2,
        "{took:?} readings"
    );
    Ok(())
}

/// A form in the primitive form is held to the claims of its relation that its
/// author knew, and was accepted by those alone. Told with the documents of
/// peers who claim the relation, in any order, it is in force as the rule its
/// author stored, whether they knew no claim, one or all, and its reads are
/// typed as they were then.
#[dialog_common::test]
async fn it_reads_a_primitive_form_by_the_claims_its_author_knew() -> Result<()> {
    const TEXT: &str = "(concept :w/t :the ww.c/t :as text)";
    const NUMBER: &str = "(concept :v/t :the ww.c/t :as integer)";
    const COLLECTION: &str = "(concept :w/all :the ww.c :as {text text})";
    let writes = |kind: &str, value: &str| {
        format!(
            "(concept :m/in :the zz.m/in :as {kind})
(deduce {{:when #{{(?t :m/in ?n)}} :assert #{{(:memory claim-one {{:the :ww.c/t :of ?t :is {value}}})}}}})"
        )
    };
    let reads = "(concept :m/out :the zz.m/out :as text)
(deduce {:when #{(:memory claim-one {:the :ww.c/t :of ?t :is ?n})} :assert #{(?t :m/out ?n)}})";
    // More relations than every combination of is tried.
    let each = |form: &dyn Fn(usize) -> String| (0..8).map(form).collect::<Vec<_>>().join("\n");
    let claimed = each(&|at| format!("(concept :w/t{at} :the ww.c/t{at} :as text)"));
    let written = each(&|at| {
        format!(
            "(deduce {{:when #{{(?t :m/in ?n)}} :assert #{{(:memory claim-one {{:the :ww.c/t{at} :of ?t :is 7}})}}}})"
        )
    });
    let written = format!("(concept :m/in :the zz.m/in :as text)\n{written}");
    // What the author knew, the form, and what peers claim beside it.
    let cases: [(&[&str], String, &[&str]); 10] = [
        (&[], written, &[&claimed]),
        (&[], writes("text", "7"), &[TEXT]),
        (&[], writes("text", "7"), &[COLLECTION]),
        (&[], writes("any", "?n"), &[TEXT]),
        (&[TEXT], writes("any", "?n"), &[]),
        (&[TEXT], writes("any", "?n"), &[NUMBER]),
        (&[NUMBER], writes("any", "?n"), &[TEXT]),
        (&[TEXT, NUMBER], writes("any", "?n"), &[]),
        (&[TEXT], reads.to_string(), &[]),
        (&[TEXT], reads.to_string(), &[NUMBER]),
    ];
    let mut distinct = std::collections::BTreeSet::new();
    for (known, form, since) in &cases {
        let (env, peer) = test_session_with_peer().await;
        let repo = test_repo(&env, &peer).await;
        let branch = repo.branch("main").open().perform(&env).await?;
        let fresh = Analyzer::new()?;
        let mut stored = Vec::new();
        let form = form.as_str();
        let texts: Vec<&str> = (known.iter().copied())
            .chain([form])
            .chain(since.iter().copied())
            .collect();
        for text in &texts {
            let checked = dialog_notation::check_on(&fresh, &branch, text, &env).await?;
            let checked = taken(checked).context(form.to_string())?;
            if *text == form {
                stored = rules(&checked);
            }
            apply(&mut fresh.clone(), &branch, &checked, &env).await?;
        }
        assert!(!stored.is_empty(), "{form}");
        distinct.extend(stored.clone());
        for texts in orders(&texts) {
            let documents = landed(&mut Analyzer::new()?, &branch, &texts, &env).await?;
            for (text, document) in texts.iter().zip(&documents) {
                assert_eq!(refusals(document), [], "{texts:?}: {text}");
                if *text == form {
                    assert_eq!(rules(document), stored, "{texts:?}");
                }
            }
        }
    }
    // Which claims were known tells the rules of one text apart.
    assert!(distinct.len() > 3, "{distinct:?}");
    Ok(())
}

/// Where one author wrote a view of a name and another a claim of it, a value is
/// taken back of the claim, whether or not the view's holds it: what a view
/// brings yields to a claim that is written, and a retraction is of that,
/// whatever its type.
#[dialog_common::test]
async fn it_takes_back_of_the_written_claim_beside_a_view() -> Result<()> {
    const VIEW: &str = "(concept :item/title :the app.item/title :as text)
(view/html (?i :item/page [:p ?t]) (?i :item/title ?t))";
    const WRITTEN: &str = "(concept :item/page :the app.item/page :as text)";
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let knowing =
        || -> Result<Analyzer> { Ok(Analyzer::new()?.with_policies(dialog_html::policies())) };
    for text in [VIEW, WRITTEN] {
        let mut author = knowing()?;
        let checked = taken(check(&author, text))?;
        apply(&mut author, &branch, &checked, &env).await?;
    }
    for texts in orders(&[VIEW, WRITTEN]) {
        let mut analyzer = knowing()?;
        for document in landed(&mut analyzer, &branch, &texts, &env).await? {
            assert_eq!(refusals(&document), [], "{texts:?}");
        }
        for value in [r#""x""#, r#"{:html "x"}"#, "_"] {
            let text = format!("(retract (i:1 :item/page {value}))");
            let checked = taken(check(&analyzer, &text))?;
            let steps = format!("{:?}", checked.steps());
            assert!(
                steps.contains("app.item/page") && !steps.contains("concept.item"),
                "{text}: {steps}"
            );
        }
    }
    Ok(())
}

/// The claims `count` peers write of `:k/n`, `:k/u` and `:k/end`, each of
/// attributes of its own, and the types those the author knows have.
fn peers_claims(count: usize) -> Vec<String> {
    (0..count)
        .map(|at| {
            format!(
                "(concept :k/n :the aa.p{at}/n :as text) (concept :k/u :the aa.p{at}/u :as text)
                 (concept :k/end :the aa.p{at}/end :as {{:item entity}})"
            )
        })
        .collect()
}

/// What a check accepted is in force after the branch is opened, whichever
/// documents are told: a rule, a chain, an effect, a view and what reads one,
/// and forms in the primitive form, told without the documents that claim the
/// names or declare the view. Peers claim the names too, for attributes of
/// their own, before or after the author: which claim was meant does not turn
/// on what arrived first.
#[dialog_common::test]
async fn it_has_in_force_what_was_accepted_whichever_documents_are_told() -> Result<()> {
    const CLAIMS: &str = "(concept :k/n :the app.k/n :as text) (concept :k/u :the app.k/u :as text)
         (concept :k/end :the app.k/end :as {:item entity}) (concept :k/d :the app.k/d :as natural)";
    const SHOWN: &str = "(view/html (?t :k/row [:p ?n]) (?t :k/n ?n))";
    const LATER: [&str; 8] = [
        "(rule (deduce (?t :k/u ?n)) (?t :k/n ?n))",
        "(rule (deduce (?t :app.o/x ?n)) (?t :k/n ?n)) (rule (deduce (?t :app.o/y ?n)) (?t :app.o/x ?n))",
        r#"(rule (?t :k/n _) (?c :k/end! {:item ?t}) (assert (?t :k/u "b")) @name :app.e/n)"#,
        "(view/html (?t :k/line [:b ?n]) (?t :k/n ?n))",
        "(rule (deduce (?t :app.o/shown ?r)) (?t :k/row ?r))",
        "(deduce {:when #{(?t :k/n _)} :assert #{(:memory claim-one {:the :app.k/d :of ?t :is 7})}})",
        "(rule (deduce (?t :app.o/count {:sum (count ?n)})) (?t :k/d _) (?t :k/n ?n))",
        "(rule (deduce (?t :app.o/named ?n)) (app/named ?t ?n))",
    ];
    let new = || Ok::<_, Error>(Analyzer::new()?.with_policies(dialog_html::policies()));
    let mut wrong = Vec::new();
    for peers in [0, 1, 9] {
        for first in [false, true] {
            let (env, peer) = test_session_with_peer().await;
            let repo = test_repo(&env, &peer).await;
            let branch = repo.branch("main").open().perform(&env).await?;
            let theirs = peers_claims(peers);
            let mut author = new()?;
            let mut meant = Vec::new();
            let land = async |text: &str, whose: &mut Analyzer| -> Result<Vec<String>> {
                let checked = match text.contains("app/named") {
                    true => check_on(whose, &branch, text, &env).await?,
                    false => check(whose, text),
                };
                let checked = taken(checked)?;
                let stored = rules(&checked);
                apply(whose, &branch, &checked, &env).await?;
                Ok(stored)
            };
            if first {
                for text in &theirs {
                    land(text, &mut new()?).await?;
                }
            }
            // With a peer's claims beside, a check refuses the word: it does not
            // tell which of them its rule means.
            let word = !first || peers == 0;
            for text in [CLAIMS, SHOWN] {
                land(text, &mut author).await?;
            }
            if word {
                land(NAMED, &mut author).await?;
            }
            let mut later = LATER.to_vec();
            later.retain(|text| word || !text.contains("app/named"));
            for text in &later {
                meant.push(land(text, &mut author).await?);
            }
            if !first {
                for text in &theirs {
                    land(text, &mut new()?).await?;
                }
            }
            let mut told: Vec<(Vec<&str>, Vec<&Vec<String>>)> = (later.iter().zip(&meant))
                .map(|(text, meant)| (vec![*text], vec![meant]))
                .collect();
            told.push((later.clone(), meant.iter().collect()));
            told.push((
                later.iter().rev().copied().collect(),
                meant.iter().rev().collect(),
            ));
            // As their authors stored them, and then with no rule that says which
            // form it came of.
            let formless = told.clone().into_iter().map(|told| (false, told));
            let told = told.into_iter().map(|told| (true, told)).chain(formless);
            for (formed, (texts, meant)) in told {
                if !formed && !stored(&branch, &env, FORM).await?.is_empty() {
                    forget_forms(&branch, &env).await?;
                }
                let documents = landed(&mut new()?, &branch, &texts, &env).await?;
                for ((document, text), meant) in documents.iter().zip(&texts).zip(meant) {
                    let said = refusals(document);
                    if !said.is_empty() || rules(document) != *meant {
                        wrong.push(format!(
                            "{peers} peers, first {first}, forms {formed}, of {}: {text}: {said:?}",
                            texts.len()
                        ));
                    }
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
    Ok(())
}

/// The claims the forms of the tests below are read by.
const HELD: &str = "(concept :k/n :the app.k/n :as text) (concept :k/u :the app.k/u :as text)";

/// A word of an author's own for a premise.
const NAMED: &str =
    "(rule (deduce (?f :syntax-expansion* `(?t :k/n ?n))) (?f :syntax-form `(app/named ?t ?n)))";

/// What says which form a rule came of.
const FORM: &str = "dialog.source/form";

/// A rule a document keeps is stored with the form of the document it came of,
/// what its author wrote: a deduction, each conclusion of one rule, an effect
/// and one written with a word of the author's. Two forms that come to one rule are two of it. Neither layout nor
/// a comment makes another form, nor does what is said of it.
#[dialog_common::test]
async fn it_stores_with_a_rule_each_form_it_came_of() -> Result<()> {
    let forms = [
        ("(rule (deduce (?t :k/u ?n)) (?t :k/n ?n))", 1),
        (
            "; the same\n(rule\n  (deduce (?t :k/u ?n)) ; as before\n  (?t :k/n ?n)\n  @description \"it\")",
            1,
        ),
        ("(rule (deduce (?t :k/u ?m)) (?t :k/n ?m))", 2),
        (
            "(rule (deduce (?t :app.o/a ?n)) (deduce (?t :app.o/b ?n)) (?t :k/n ?n))",
            4,
        ),
        (
            r#"(rule (?t :k/n _) @name :app.e/n (assert (?t :k/u "b")))"#,
            5,
        ),
        (r#"(rule (?t :k/n _) (assert (?t :k/u "b")))"#, 5),
        ("(rule (deduce (?t :k/u ?n)) (app/named ?t ?n))", 6),
    ];
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let mut author = Analyzer::new()?;
    for text in [HELD, NAMED] {
        let checked = taken(check_on(&author, &branch, text, &env).await?)?;
        apply(&mut author, &branch, &checked, &env).await?;
    }
    let mut rule = BTreeSet::new();
    for (at, (form, expected)) in forms.into_iter().enumerate() {
        let checked = taken(check_on(&author, &branch, form, &env).await?)?;
        let kept = rules(&checked);
        apply(&mut author, &branch, &checked, &env).await?;
        let facts = stored(&branch, &env, FORM).await?;
        assert_eq!(facts.len(), expected, "{form}: {facts:?}");
        let sized = |is: &Value| matches!(is, Value::Bytes(form) if form.len() == 16);
        assert!(facts.iter().all(|(_, is)| sized(is)), "{facts:?}");
        for kept in &kept {
            let of: Entity = kept.parse()?;
            assert!(facts.iter().any(|(entity, _)| *entity == of), "{form}");
        }
        if at < 3 || form.contains("app/named") {
            rule.extend(kept);
        }
    }
    assert_eq!(rule.len(), 1, "one rule of three forms");

    // A rule stored without its form, as one saved in Rust or before, has it once
    // a document that keeps it is applied again.
    let before = stored(&branch, &env, FORM).await?;
    forget_forms(&branch, &env).await?;
    let mut again = Analyzer::new()?;
    for (form, _) in forms {
        let checked = taken(check_on(&again, &branch, form, &env).await?)?;
        apply(&mut again, &branch, &checked, &env).await?;
    }
    assert_eq!(stored(&branch, &env, FORM).await?, before);
    Ok(())
}

/// What says which form a rule came of goes with the rule, however it goes:
/// uninstalled, in the document that defines it too, or retracted in Rust. The
/// form is then held no more, whichever documents are told.
#[dialog_common::test]
async fn it_holds_no_form_of_a_rule_that_is_gone() -> Result<()> {
    for form in [
        "(rule (deduce (?t :k/u ?n)) (?t :k/n ?n))",
        r#"(rule (?t :k/n _) (assert (?t :k/u "b")))"#,
    ] {
        for way in ["uninstalled", "in one document", "in Rust"] {
            let (env, peer) = test_session_with_peer().await;
            let repo = test_repo(&env, &peer).await;
            let branch = repo.branch("main").open().perform(&env).await?;
            let mut author = Analyzer::new()?;
            let claims = taken(check(&author, HELD))?;
            apply(&mut author, &branch, &claims, &env).await?;
            let checked = taken(check(&author, form))?;
            let kept = rules(&checked);
            let [entity] = &kept[..] else {
                bail!("one rule: {kept:?}");
            };
            let gone = format!("(uninstall {entity})");
            if way == "in one document" {
                let both = taken(check(&author, &format!("{form}\n{gone}")))?;
                apply(&mut author, &branch, &both, &env).await?;
            } else {
                apply(&mut author, &branch, &checked, &env).await?;
                assert_eq!(stored(&branch, &env, FORM).await?.len(), 1, "{form}");
            }
            if way == "uninstalled" {
                let gone = taken(check(&author, &gone))?;
                apply(&mut author, &branch, &gone, &env).await?;
            }
            if way == "in Rust" {
                let step = checked.steps()[0].clone();
                let retracted = branch.transact(|transaction| {
                    let transaction = match &step {
                        Step::Deduce(rule) => transaction.retract((**rule).clone()),
                        Step::Induce(rule) => transaction.retract((**rule).clone()),
                        step => panic!("no rule: {step:?}"),
                    };
                    async move { Ok::<_, CommitError>(transaction) }
                });
                retracted.perform(&env).await?;
            }
            let left = stored(&branch, &env, FORM).await?;
            assert!(left.is_empty(), "{way}: {form}: {left:?}");
            for texts in [vec![HELD, form], vec![form]] {
                let documents = landed(&mut Analyzer::new()?, &branch, &texts, &env).await?;
                let said = documents.last().map(refusals).unwrap_or_default();
                assert!(
                    matches!(said.as_slice(), [Error::Unheld(..)]),
                    "{way}: {form}: {said:?}"
                );
            }
        }
    }
    Ok(())
}

/// A peer may write of a rule that it came of a form it did not. A form told
/// without the claims it is read by is then taken to be in force, though the
/// branch runs no rule of it, and one told with them is not. No answer changes,
/// everything else is in force as before, and the fact can be asked for. One
/// that is no form at all, or on what is no rule, changes nothing.
#[dialog_common::test]
async fn it_answers_as_before_beside_a_form_a_peer_made_up() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let (form, other) = (
        "(rule (deduce (?t :k/u ?n)) (?t :k/n ?n))",
        "(rule (deduce (?t :app.o/kept ?n)) (?t :k/n ?n))",
    );
    let mut author = Analyzer::new()?;
    for text in [HELD, r#"(assert (t:1 :k/n "a"))"#, form, other] {
        let checked = taken(check(&author, text))?;
        apply(&mut author, &branch, &checked, &env).await?;
    }
    let entity = rules(&taken(check(&author, form))?);
    let of: Entity = entity[0].parse()?;
    let facts = stored(&branch, &env, FORM).await?;
    let (_, is) = facts
        .iter()
        .find(|(entity, _)| *entity == of)
        .context("its form")?
        .clone();
    let gone = taken(check(&author, &format!("(uninstall {of})")))?;
    apply(&mut author, &branch, &gone, &env).await?;

    let mut made_up = Changes::new();
    for (of, is) in [
        (of.clone(), is.clone()),
        (of.clone(), Value::String("no form".into())),
        ("no:rule".parse()?, Value::Bytes(vec![1; 16])),
    ] {
        let the = FORM.parse()?;
        RuleFact { the, of, is }.assert(&mut made_up);
    }
    arrive(&branch, &env, made_up).await?;

    let branch = repo.branch("main").load().perform(&env).await?;
    let mut analyzer = Analyzer::new()?;
    let documents = landed(&mut analyzer, &branch, &[form, other], &env).await?;
    assert_eq!(refusals(&documents[0]), [], "taken at its word");
    assert_eq!(refusals(&documents[1]), []);
    let documents = landed(&mut analyzer, &branch, &[HELD, form, other], &env).await?;
    let said = refusals(&documents[1]);
    assert!(matches!(said.as_slice(), [Error::Unheld(..)]), "{said:?}");
    assert_eq!(refusals(&documents[2]), []);

    for (select, answer) in [
        ("(select (?t :k/u ?n))", vec![]),
        (
            "(select (?t :app.o/kept ?n))",
            vec![r#"(t:1 :app.o/kept "a")"#],
        ),
    ] {
        assert_eq!(rows(&author, &branch, select, &env).await?, answer);
    }
    assert!(
        stored(&branch, &env, FORM)
            .await?
            .contains(&(of.clone(), is))
    );
    // Uninstalling the rule takes what was made up of it, though it is not held.
    let gone = taken(check(&author, &format!("(uninstall {of})")))?;
    apply(&mut author, &branch, &gone, &env).await?;
    let left = stored(&branch, &env, FORM).await?;
    assert!(!left.iter().any(|(entity, _)| *entity == of), "{left:?}");
    Ok(())
}

/// A rule is held by the fact its own kind is found by: an uninstalled
/// deduction is not held by the index of effects a peer writes beside its body,
/// nor an uninstalled effect by that of deductions, as the branch runs neither.
#[dialog_common::test]
async fn it_holds_no_uninstalled_rule_by_the_index_of_another_kind() -> Result<()> {
    let claims = "(concept :k/n :the app.k/n :as text) (concept :k/u :the app.k/u :as text)";
    let forms = [
        ("(rule (deduce (?t :k/u ?n)) (?t :k/n ?n))", on_attr()),
        (
            "(rule (?t :k/n ?n) (assert (?t :k/u ?n)) @name :app.e/n)",
            derives_attr(),
        ),
    ];
    for (form, index) in forms {
        let (env, peer) = test_session_with_peer().await;
        let repo = test_repo(&env, &peer).await;
        let branch = repo.branch("main").open().perform(&env).await?;
        let mut author = Analyzer::new()?;
        for text in [claims, form] {
            let checked = taken(check(&author, text))?;
            apply(&mut author, &branch, &checked, &env).await?;
        }
        let entity =
            rules(&landed(&mut Analyzer::new()?, &branch, &[claims, form], &env).await?[1]);
        let [entity] = &entity[..] else {
            bail!("one rule: {entity:?}");
        };
        let gone = taken(check(&author, &format!("(uninstall {entity})")))?;
        apply(&mut author, &branch, &gone, &env).await?;
        let mut stored = Changes::new();
        RuleFact {
            the: index,
            of: entity.parse()?,
            is: Value::Entity("on:app.k/n".parse()?),
        }
        .assert(&mut stored);
        arrive(&branch, &env, stored).await?;
        // Told with the claims, and without.
        for texts in [vec![claims, form], vec![form]] {
            let documents = landed(&mut Analyzer::new()?, &branch, &texts, &env).await?;
            let said = documents.last().map(refusals).unwrap_or_default();
            assert!(
                matches!(said.as_slice(), [Error::Unheld(_, rules)] if rules.as_slice() == from_ref(entity)),
                "{form}: {said:?}"
            );
        }
    }
    Ok(())
}

/// A rule that writes is told by its head, which is its command wherever it
/// stands among the premises: where nine peers claim its names it is in force as
/// the rule its author stored, and none of theirs.
#[dialog_common::test]
async fn it_tells_a_rule_that_writes_by_its_command_after_a_fact() -> Result<()> {
    let claims = "(concept :k/n :the app.k/n :as text) (concept :k/u :the app.k/u :as text)
                  (concept :k/end :the app.k/end :as {:item entity})";
    let rule =
        r#"(rule (?t :k/n _) (?c :k/end! {:item ?t}) (assert (?t :k/u "b")) @name :app.e/n)"#;
    for name in ["n", "end"] {
        let (env, peer) = test_session_with_peer().await;
        let repo = test_repo(&env, &peer).await;
        let branch = repo.branch("main").open().perform(&env).await?;
        let mut author = Analyzer::new()?;
        let checked = taken(check(&author, claims))?;
        apply(&mut author, &branch, &checked, &env).await?;
        let checked = taken(check(&author, rule))?;
        let meant = rules(&checked);
        apply(&mut author, &branch, &checked, &env).await?;
        let kind = match name {
            "end" => "{:item entity}",
            _ => "text",
        };
        let theirs: Vec<String> = (0..9)
            .map(|at| format!("(concept :k/{name} :the aa.p{at}/{name} :as {kind})"))
            .collect();
        for text in &theirs {
            let mut other = Analyzer::new()?;
            let checked = taken(check(&other, text))?;
            apply(&mut other, &branch, &checked, &env).await?;
        }
        let mut told = vec![claims, rule];
        told.extend(theirs.iter().map(String::as_str));
        let documents = landed(&mut Analyzer::new()?, &branch, &told, &env).await?;
        assert_eq!(refusals(&documents[1]), [], "{name}");
        assert_eq!(rules(&documents[1]), meant, "{name}");
    }
    Ok(())
}
