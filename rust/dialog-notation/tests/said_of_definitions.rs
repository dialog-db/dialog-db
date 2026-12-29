//! What is said of a form, `@key value`, as facts about each definition
//! the form gives (#1464).

use anyhow::{Context, Result};
use dialog_notation::apply::Writer;
use dialog_notation::compiler::{check, check_forms};
use dialog_notation::{Analyzer, ApplyError, Checked, Error, Step, apply, compile, parse};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_repository::Branch;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// What the documents write and read.
const CLAIMS: &str = r#"
    (concept :todo/title :the xyz.todo/title :as text)
    (concept :todo/loud :the xyz.todo.loud/title :as text)
    (concept :todo/seen :the xyz.todo.seen/title :as text)
    (concept :my/tag :the xyz.my/tag :as entity)
    (concept :my/rank :the xyz.my/rank :as natural)
    (concept :said/name :the dialog.meta/name :as any)"#;

const DEDUCE: &str = "(deduce {:when #{(?t :todo/title ?x)} :assert #{(?t :todo/loud ?x)}}";

/// What reads every name, and what reads every tag.
const NAMES: &str = "(select (?d :said/name* ?n))";
const TAGS: &str = "(select (?d :my/tag* ?v))";

/// `text` applied to `branch`, and its answers as text, sorted.
async fn submit<E: Writer>(
    analyzer: &mut Analyzer,
    branch: &Branch,
    operator: &E,
    text: &str,
) -> Result<Vec<String>, ApplyError> {
    let checked = check(analyzer, text);
    let applied = apply(analyzer, branch, &checked, operator).await?;
    let mut rows = Vec::new();
    for form in applied.answers.forms {
        if let Ok(answered) = form.answered {
            rows.extend(answered.iter().map(ToString::to_string));
        }
    }
    rows.sort();
    Ok(rows)
}

/// An analyzer that read [`CLAIMS`].
fn analyzer() -> Result<Analyzer> {
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = check(&analyzer, CLAIMS);
    assert_eq!(checked.refusals().next(), None);
    analyzer.applied(&checked);
    Ok(analyzer)
}

/// The rules `text` installs, as a row names each.
fn rules(text: &str) -> Result<Vec<String>> {
    Ok(check(&analyzer()?, text)
        .steps()
        .iter()
        .filter_map(|step| match step {
            Step::Deduce(rule) => Some(rule.this().to_string()),
            Step::Induce(rule) => Some(rule.this().to_string()),
            _ => None,
        })
        .collect())
}

/// The refusals of `text`, each with the text it is said at.
fn refused(text: &str) -> Result<Vec<(Error, String)>> {
    let checked = check(&analyzer()?, text);
    assert!(checked.steps().is_empty(), "nothing of it is kept");
    Ok(checked
        .refusals()
        .filter_map(|said| {
            let at = said.span.and_then(|span| span.text(text)).unwrap_or("");
            Some((said.refusal.clone()?, at.to_string()))
        })
        .collect())
}

/// A rule goes by the same entity whatever is said of it, and what is
/// said is there to read, on a branch and under a relation of one's own.
#[dialog_common::test]
async fn it_writes_what_is_said_of_a_rule_on_its_entity() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let mut analyzer = analyzer()?;
    let said = format!("{DEDUCE} @name :todo/loudly @my/tag* :a/b, :c/d)");
    let [rule] = rules(&said)?
        .try_into()
        .map_err(|_| anyhow::anyhow!("one"))?;
    assert_eq!(rules(&format!("{DEDUCE})"))?, std::slice::from_ref(&rule));
    submit(&mut analyzer, &branch, &operator, &said).await?;
    assert_eq!(
        submit(&mut analyzer, &branch, &operator, NAMES).await?,
        [format!("({rule} :said/name* :todo/loudly)")]
    );
    assert_eq!(
        submit(&mut analyzer, &branch, &operator, TAGS).await?,
        [
            format!("({rule} :my/tag* :a/b)"),
            format!("({rule} :my/tag* :c/d)")
        ]
    );
    Ok(())
}

/// Each definition a form gives has the fact: both rules an `induce` of
/// two heads comes to, a concept and the rule that derives it, and a
/// claim.
#[dialog_common::test]
async fn it_says_it_of_each_definition_of_the_form() -> Result<()> {
    let two = "(induce {:when   #{(?t :todo/title ?x)}
                        :assert #{(?t :todo/seen ?x) (?t :todo/loud ?x)}} @name :todo/both)";
    let count = |text: &str| -> Result<usize> {
        let checked = check(&analyzer()?, text);
        assert_eq!(checked.refusals().next(), None);
        Ok(checked
            .steps()
            .iter()
            .filter(|step| matches!(step, Step::Relate(_)))
            .count())
    };
    let installed = rules(two)?.len();
    assert!(installed > 0);
    assert_eq!(count(two)?, installed);
    let concept = "(concept :todo/item :the xyz.todo/item :as {:title text})
                   (rule (deduce (?t :todo/item {:title ?x})) (?t :todo/title ?x) @name :todo/item)";
    let checked = check(&analyzer()?, concept);
    let mut of: Vec<String> = checked
        .steps()
        .iter()
        .filter_map(|step| match step {
            Step::Relate(meta) => Some(meta.of.to_string()),
            _ => None,
        })
        .collect();
    of.sort();
    let rule = checked.steps().iter().find_map(|step| match step {
        Step::Deduce(rule) => Some(rule),
        _ => None,
    });
    let rule = rule.context("a concept is derived by a rule")?;
    let concluded = rule.conclusion().this().to_string();
    assert_eq!(of, [concluded, rule.this().to_string()]);
    assert_eq!(
        count("(concept :todo/due :the xyz.todo/due :as text @name :todo/due)")?,
        1
    );
    Ok(())
}

/// Two forms that differ in what is said of them are one rule, and it has
/// what both say, in one document and across documents. Uninstalled, it keeps
/// its names, as it keeps its body.
#[dialog_common::test]
async fn it_keeps_what_two_forms_say_of_one_rule() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let mut analyzer = analyzer()?;
    let named = |name: &str| format!("{DEDUCE} @name :{name})");
    let [rule] = rules(&named("n/a"))?
        .try_into()
        .map_err(|_| anyhow::anyhow!("one"))?;
    let both = format!("{} {}", named("n/a"), named("n/b"));
    submit(&mut analyzer, &branch, &operator, &both).await?;
    submit(&mut analyzer, &branch, &operator, &named("n/c")).await?;
    let row = |name: &str| format!("({rule} :said/name* :{name})");
    assert_eq!(
        submit(&mut analyzer, &branch, &operator, NAMES).await?,
        [row("n/a"), row("n/b"), row("n/c")]
    );
    let gone = format!("(uninstall {rule})");
    for text in [gone.clone(), format!("{} {gone}", named("n/a"))] {
        submit(&mut analyzer, &branch, &operator, &text).await?;
        assert_eq!(
            submit(&mut analyzer, &branch, &operator, NAMES).await?,
            [row("n/a"), row("n/b"), row("n/c")]
        );
        let title = "(assert (x:1 :todo/title \"a\")) (select (?t :todo/loud ?x))";
        let loud = submit(&mut analyzer, &branch, &operator, title).await?;
        assert_eq!(loud, Vec::<String>::new(), "{text}");
    }
    Ok(())
}

/// A peer that named the same rule otherwise is no error: a claim of
/// several names reads both, and one of a single name the elected one.
#[dialog_common::test]
async fn it_reads_the_name_a_peer_gave_the_same_rule_beside_its_own() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let here = repo.branch("main").open().perform(&operator).await?;
    let there = repo.branch("other").open().perform(&operator).await?;
    here.set_upstream(&there).perform(&operator).await?;
    let (mut ours, mut theirs) = (analyzer()?, analyzer()?);
    let named = |name: &str| format!("{DEDUCE} @name :{name})");
    submit(&mut ours, &here, &operator, &named("n/ours")).await?;
    submit(&mut theirs, &there, &operator, &named("n/theirs")).await?;
    here.pull(dialog_repository::Download::MinimalRanges)
        .perform(&operator)
        .await?;
    let rows = submit(&mut ours, &here, &operator, NAMES).await?;
    assert_eq!(rows.len(), 2, "{rows:?}");
    let mut single = Analyzer::new()?.with_policies(dialog_html::policies());
    let one = submit(
        &mut single,
        &here,
        &operator,
        "(concept :said/one :the dialog.meta/name :as any) (select (?d :said/one ?n))",
    )
    .await?;
    // The claim the document reads through has a name too: its own.
    let of_the_rule = one
        .iter()
        .filter(|row| row.starts_with("(induce:") || row.starts_with("(deduce:"));
    assert_eq!(of_the_rule.count(), 1, "{one:?}");
    Ok(())
}

/// What cannot be said is refused at the check, at what is wrong: said of
/// a form that defines nothing or of one inside another, of a value that
/// is none or not of the relation's type, of a relation nothing claims,
/// or of one the engine keeps.
#[dialog_common::test]
fn it_refuses_what_cannot_be_said_of_a_form() -> Result<()> {
    let said = |key: &str| Error::MisplacedSaid(format!("@{key}"));
    for (text, error) in [
        ("(assert (x:1 :todo/title \"a\") @name :a/b)", said("name")),
        ("(select (?t :todo/title ?x) @name :a/b)", said("name")),
        (
            "(rule (deduce (?t :todo/loud ?x)) (?t :todo/title ?x @my/tag* :a/b))",
            said("my/tag*"),
        ),
    ] {
        let refusals = refused(text)?;
        assert_eq!(refusals.len(), 1, "{text}: {refusals:?}");
        assert_eq!(refusals[0].0, error, "{text}");
        assert!(!refusals[0].1.is_empty(), "{text} is refused at a place");
        let apart = check_forms(&analyzer()?, text);
        let place = |checked: &Checked| checked.refusals().next().and_then(|said| said.span);
        assert_eq!(place(&apart), place(&check(&analyzer()?, text)), "{text}");
    }
    // The two relations the notation has take a value of one type each.
    for (key, value) in [
        ("name", "3"),
        ("name", "\"a\""),
        ("name", "[1 2]"),
        ("name", "{:k 1}"),
        ("name", "x:1"),
        ("description", ":a/b"),
    ] {
        let refusals = refused(&format!("{DEDUCE} @{key} {value})"))?;
        assert!(
            matches!(refusals.as_slice(), [(Error::SaidType(said, _, _), at)]
                if said == key && at == value),
            "@{key} {value}: {refusals:?}"
        );
    }
    let described = check(&analyzer()?, &format!("{DEDUCE} @description \"Loud.\")"));
    assert_eq!(described.refusals().next(), None);
    assert!(
        matches!(described.steps(), [Step::Deduce(_), Step::Relate(said)]
            if said.the.to_string() == "dialog.meta/description")
    );
    for (said, at) in [
        ("@name ?x", "?x"),
        ("@my/rank \"high\"", "\"high\""),
        ("@my/unclaimed 1", "1"),
        ("@dialog.rule/name :a/b", ":a/b"),
    ] {
        let text = format!("{DEDUCE} {said})");
        let refusals = refused(&text)?;
        assert_eq!(refusals.len(), 1, "{text}: {refusals:?}");
        assert_eq!(refusals[0].1, at, "{text}: {refusals:?}");
    }
    // Nor does a claim of one's own reach what the engine keeps.
    assert!(matches!(
        refused(&format!("{DEDUCE} @said/name* :a/b)"))?.as_slice(),
        [(Error::DialogOwned(_), _)]
    ));
    Ok(())
}

/// Checked form by form, a form with a relation that is refused is left
/// out, and every other form keeps what is said of it.
#[dialog_common::test]
fn it_refuses_the_form_alone_when_forms_are_checked_apart() -> Result<()> {
    let text = format!(
        "{DEDUCE} @my/tag* :a/b)
         (rule (deduce (?t :todo/seen ?x)) (?t :todo/title ?x) @my/unclaimed 1)"
    );
    let checked = check_forms(&analyzer()?, &text);
    assert_eq!(checked.refusals().count(), 1);
    assert_eq!(checked.step_forms(), [0, 0]);
    assert!(matches!(
        checked.steps(),
        [Step::Deduce(_), Step::Assert(_)]
    ));
    // A form refused for what is said of it defines nothing for the
    // others, before it and after it, as one refused for itself.
    let claim = "(concept :q/a :the xyz.q/a :as text @my/unclaimed 1)";
    let assert = "(assert (x:1 :q/a \"s\"))";
    for text in [format!("{claim} {assert}"), format!("{assert} {claim}")] {
        let mut analyzer = analyzer()?;
        let checked = check_forms(&analyzer, &text);
        assert!(checked.steps().is_empty(), "{text}: {:?}", checked.steps());
        assert_eq!(checked.refusals().count(), 2, "{text}");
        analyzer.applied(&checked);
        assert!(check(&analyzer, assert).refusals().next().is_some());
    }
    Ok(())
}

/// `dialog.meta/` stays closed to what a document writes: a fact and a
/// rule's head of it are refused, as every name under `dialog.` is.
#[dialog_common::test]
fn it_keeps_the_names_of_definitions_from_a_document() -> Result<()> {
    for text in [
        "(assert (x:1 :said/name* :a/b))",
        "(rule (deduce (?t :said/name* ?x)) (?t :todo/title ?x))",
    ] {
        assert!(
            matches!(refused(text)?.as_slice(), [(Error::DialogOwned(_), _)]),
            "{text}: {:?}",
            refused(text)?
        );
    }
    // A tree handed past the check says so and does not lose it.
    let trees = parse("(assert (x:1 :todo/title \"a\") @name :a/b)")?;
    assert!(compile(&trees[0]).is_err());
    Ok(())
}

/// A rule a document names, retracts, and says nothing more of leaves no
/// name, and one it names and retracts beside others leaves the others
/// theirs, whether the document is checked whole or form by form.
#[dialog_common::test]
fn it_keeps_the_names_of_the_rules_a_document_does_not_retract() -> Result<()> {
    let loud = format!("{DEDUCE} @name :n/loud)");
    let seen = "(deduce {:when #{(?t :todo/title ?x)} :assert #{(?t :todo/seen ?x)}} \
                @name :n/seen)";
    let [rule] = rules(&loud)?
        .try_into()
        .map_err(|_| anyhow::anyhow!("one"))?;
    let text = format!("{loud} {seen} (uninstall {rule})");
    for checked in [check(&analyzer()?, &text), check_forms(&analyzer()?, &text)] {
        assert_eq!(checked.refusals().next(), None);
        let said: Vec<usize> = checked
            .steps()
            .iter()
            .zip(checked.step_forms())
            .filter(|(step, _)| matches!(step, Step::Relate(_)))
            .map(|(_, at)| *at)
            .collect();
        assert_eq!(said, [0, 1], "each beside its rule");
    }
    Ok(())
}

/// A document says all of it at once: a rule it names, uninstalls, and writes
/// again without a name has its name wherever it stands, whichever of the
/// forms comes first. Uninstalled last, it is out of force and keeps its name,
/// as it keeps its body. So it does where three documents say it one after
/// another.
#[dialog_common::test]
async fn it_keeps_the_name_of_a_rule_written_again_without_it() -> Result<()> {
    let named = format!("{DEDUCE} @name :n/loud)");
    let bare = format!("{DEDUCE})");
    let [rule] = rules(&named)?
        .try_into()
        .map_err(|_| anyhow::anyhow!("one"))?;
    let gone = format!("(uninstall {rule})");
    let [named, gone, bare] = [named.as_str(), gone.as_str(), bare.as_str()];
    let one = |forms: [&str; 3]| forms.join(" ");
    for (documents, stands) in [
        (vec![one([named, gone, bare])], true),
        (vec![bare.into(), one([gone, named, bare])], true),
        (vec![bare.into(), one([gone, bare, named])], true),
        (vec![one([bare, gone, named])], true),
        (vec![one([named, bare, gone])], false),
        (vec![one([bare, named, gone])], false),
        (vec![named.into(), gone.into(), bare.into()], true),
    ] {
        let (operator, peer) = test_session_with_peer().await;
        let repo = test_repo(&operator, &peer).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let mut analyzer = analyzer()?;
        for text in &documents {
            submit(&mut analyzer, &branch, &operator, text)
                .await
                .with_context(|| format!("{documents:?}"))?;
        }
        let title = "(assert (x:1 :todo/title \"a\"))";
        submit(&mut analyzer, &branch, &operator, title).await?;
        let loud = "(select (?t :todo/loud ?x))";
        let loud = submit(&mut analyzer, &branch, &operator, loud).await?;
        let names = submit(&mut analyzer, &branch, &operator, NAMES).await?;
        assert_eq!(
            (loud.len(), names.len()),
            (usize::from(stands), 1),
            "{documents:?}"
        );
    }
    Ok(())
}

/// What a chain of claims, each saying a relation of the one before, comes
/// to where the first is refused for what is said of it: every one is
/// refused. Each read refuses one, so the reads are as many as the claims.
fn refuses_a_chain(length: usize) -> Result<()> {
    let mut text = String::from("(concept :c/n0 :the xyz.c/n0 :as text @name 3)");
    for at in 1..length {
        let before = at - 1;
        text.push_str(&format!(
            "\n(concept :c/n{at} :the xyz.c/n{at} :as text @c/n{before} \"v\")"
        ));
    }
    let checked = check_forms(&analyzer()?, &text);
    assert_eq!(checked.refusals().count(), length);
    assert!(checked.steps().is_empty());
    let undeclared = checked
        .refusals()
        .filter(|said| matches!(said.refusal, Some(Error::Undeclared(_))));
    assert_eq!(undeclared.count(), length - 1);
    Ok(())
}

/// The reads of such a chain are one after another and not one within
/// another, so a long one is refused on a small stack as a short one is.
///
/// Native only: a thread is given its stack. In the browser
/// `it_refuses_a_chain_of_what_is_said` runs the chain on the stack the
/// browser gives.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
fn it_refuses_a_chain_of_what_is_said_on_a_small_stack() -> Result<()> {
    std::thread::Builder::new()
        .stack_size(256 << 10)
        .spawn(|| refuses_a_chain(120))?
        .join()
        .map_err(|_| anyhow::anyhow!("the check panicked"))?
}

/// As above, in the browser too.
#[dialog_common::test]
fn it_refuses_a_chain_of_what_is_said() -> Result<()> {
    refuses_a_chain(40)
}
