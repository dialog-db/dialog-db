//! A member approves two rules about syntax together
//! (`dialog_notation::syntax_rules::Approvals`).
//!
//! Two rules that give one form different expansions are warned of until a
//! member writes `(assert (rule:A :syntax-approved-with* rule:B))`. The
//! fact is of the space: it syncs, it covers the two rules at every form,
//! and it is read whichever rule it names first. It changes no expansion.
//! No rule may say it.

#![allow(deprecated)]

use anyhow::{Context, Result, bail};
use dialog_corpus::{Entity, Selector};
use dialog_notation::apply::Writer;
use dialog_notation::compiler::check;
use dialog_notation::syntax_rules::{self, Approvals, Eval, Rules};
use dialog_notation::{Analyzer, Error, Syntax, apply, check_on, read};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_query::attribute::AttributeStatement;
use dialog_query::stream::TryStreamExt as _;
use dialog_query::{Cardinality, DeductiveRule, Relation};
use dialog_repository::{Branch, CommitError, Download, RuleError};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const WAYS: [Eval; 2] = [Eval::Inverted, Eval::Engine];

/// Three rules, each with an expansion of its own for `(app/overdue …)`;
/// the first two take `(app/due …)` too.
const FLAG: &str = r#"(rule (deduce (?f :syntax-expansion* `(assert (?t :todo/overdue true)))) @name :app/flag
  (?f :syntax-form `(app/overdue ?t)))"#;
const LATE: &str = r#"(rule (deduce (?f :syntax-expansion* `(assert (?t :todo/late true)))) @name :app/late
  (?f :syntax-form `(app/overdue ?t)))"#;
const NOTE: &str = r#"(rule (deduce (?f :syntax-expansion* `(assert (?t :todo/note "overdue")))) @name :app/note
  (?f :syntax-form `(app/overdue ?t)))"#;

/// The claims of what the expansions write.
const CLAIMS: &str = "(concept :todo/overdue :the demo.todo/overdue :as boolean)
(concept :todo/late :the demo.todo/late :as boolean)
(concept :todo/note :the demo.todo/note :as text)";

fn tree(text: &str) -> Result<Syntax> {
    Ok(Syntax::try_from(read(text)?.first().context("a form")?)?)
}

/// The rules `texts` write, and the entity of each.
fn rules(texts: &[&str], eval: Eval) -> Result<(Rules, Vec<Entity>)> {
    let rules = Rules::read_by(&texts.join("\n"), eval)?;
    let told = rules.told().to_vec();
    Ok((rules, told))
}

/// The rules `texts` write in a document with [`CLAIMS`], which say what the
/// names of their templates mean, and the entity of each.
fn claimed(texts: &[&str]) -> Result<(Rules, Vec<Entity>)> {
    let claims = read(CLAIMS)?;
    let claims = claims.iter().map(Syntax::try_from);
    let claims = claims.collect::<Result<Vec<_>, _>>()?;
    let rules = texts
        .iter()
        .map(|text| Ok(syntax_rules::stored(&tree(text)?, &claims)?))
        .collect::<Result<Vec<_>>>()?;
    let told = rules.iter().map(|rule| rule.entity().clone()).collect();
    Ok((Rules::of(&syntax_rules::told(&rules)?)?, told))
}

/// `one` approved with `other`, as a member writes it.
fn approval(one: &Entity, other: &Entity) -> String {
    format!("(assert ({one} :syntax-approved-with* {other}))")
}

/// `text` checked and committed to `branch`.
async fn write<E: Writer>(branch: &Branch, text: &str, operator: &E) -> Result<()> {
    let mut analyzer = Analyzer::new()?;
    let checked = check(&analyzer, text);
    if let Some(refused) = checked.refusals().next() {
        bail!("{text}: {}", refused.message);
    }
    apply(&mut analyzer, branch, &checked, operator).await?;
    Ok(())
}

/// What `form` comes to by `rules` where `branch` is what is approved:
/// its forms, and the pairs warned of by the names of the rules.
async fn expanded<E: Writer>(
    rules: &Rules,
    form: &str,
    branch: &Branch,
    operator: &E,
) -> Result<(Vec<String>, Vec<String>)> {
    let made = rules
        .expand_approved(&[tree(form)?], &Approvals::of(branch), operator)
        .await?
        .remove(0)?;
    let mut pairs = Vec::new();
    for warning in &made.warnings {
        let names: Vec<&str> = warning
            .split('`')
            .filter_map(|part| part.split_once('#'))
            .map(|(name, _)| name)
            .collect();
        pairs.push(names.join(" "));
    }
    Ok((made.forms.iter().map(ToString::to_string).collect(), pairs))
}

/// Approved with either rule first, the two are warned of no more, at any
/// form, and both still take part. The fact is a plain one: it is written
/// with no claim of the relation, and a `select` reads it.
#[dialog_common::test]
async fn a_pair_approved_either_way_round_is_not_warned_of() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    for eval in WAYS {
        let (rules, told) = rules(&[FLAG, LATE], eval)?;
        for (one, other) in [(&told[0], &told[1]), (&told[1], &told[0])] {
            let repo = test_repo(&operator, &profile).await;
            let branch = repo.branch("main").open().perform(&operator).await?;
            let (before, pairs) =
                expanded(&rules, "(app/overdue todo:1)", &branch, &operator).await?;
            assert_eq!(pairs, ["app/flag app/late"], "{eval:?}");
            assert_eq!(before.len(), 2, "{eval:?}: {before:?}");

            write(&branch, &approval(one, other), &operator).await?;
            for form in ["(app/overdue todo:1)", "(app/overdue todo:2)"] {
                let (forms, pairs) = expanded(&rules, form, &branch, &operator).await?;
                assert!(pairs.is_empty(), "{eval:?}: {form}: {pairs:?}");
                assert_eq!(forms.len(), 2, "{eval:?}: {forms:?}");
            }

            let mut analyzer = Analyzer::new()?;
            let select = "(select (?one :syntax-approved-with* ?other))";
            let checked = check(&analyzer, select);
            let applied = apply(&mut analyzer, &branch, &checked, &operator).await?;
            let rows = applied.answers.forms[0].answered.as_ref();
            let rows = rows.map_err(|error| anyhow::anyhow!("{error}"))?;
            assert_eq!(
                rows.iter().map(ToString::to_string).collect::<Vec<_>>(),
                [format!("({one} :syntax-approved-with* {other})")]
            );
        }
    }
    Ok(())
}

/// The warning says the form to write, and that form, written as it
/// stands, is the approval.
#[dialog_common::test]
async fn the_warning_says_the_approval_to_write() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let (rules, _) = rules(&[FLAG, LATE], Eval::Inverted)?;
    let forms = [tree("(app/overdue todo:1)")?];
    let warned = rules.expand(&forms, &operator).await?.remove(0)?;
    let [warning] = warned.warnings.as_slice() else {
        bail!("one warning: {:?}", warned.warnings);
    };
    let form = warning
        .split('`')
        .find(|part| part.starts_with("(assert (deduce:"))
        .context("a form to write")?;
    write(&branch, form, &operator).await?;
    let (_, pairs) = expanded(&rules, "(app/overdue todo:1)", &branch, &operator).await?;
    assert!(pairs.is_empty(), "{pairs:?}");
    Ok(())
}

/// Of three rules, two pairs approved leave the third: that A goes with B
/// and with C does not say that B goes with C.
#[dialog_common::test]
async fn an_approval_is_of_one_pair() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    for eval in WAYS {
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let (rules, told) = rules(&[FLAG, LATE, NOTE], eval)?;
        let form = "(app/overdue todo:1)";
        let (_, pairs) = expanded(&rules, form, &branch, &operator).await?;
        assert_eq!(pairs.len(), 3, "{eval:?}: {pairs:?}");
        write(&branch, &approval(&told[0], &told[1]), &operator).await?;
        write(&branch, &approval(&told[2], &told[0]), &operator).await?;
        let (_, pairs) = expanded(&rules, form, &branch, &operator).await?;
        assert_eq!(pairs, ["app/late app/note"], "{eval:?}");
    }
    Ok(())
}

/// A rule edited is another rule, so its pair is warned of again; a name
/// is no part of the rule, so a rule renamed is not.
#[dialog_common::test]
async fn an_edited_rule_is_asked_about_again() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    for eval in WAYS {
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let (_, told) = rules(&[FLAG, LATE], eval)?;
        write(&branch, &approval(&told[0], &told[1]), &operator).await?;
        let form = "(app/overdue todo:1)";

        let renamed = LATE.replace(":app/late", ":app/tardy");
        let (kept, _) = rules(&[FLAG, &renamed], eval)?;
        let (_, pairs) = expanded(&kept, form, &branch, &operator).await?;
        assert!(pairs.is_empty(), "{eval:?}: {pairs:?}");

        let changed = LATE.replace("true", "false");
        let (edited, _) = rules(&[FLAG, &changed], eval)?;
        let (_, pairs) = expanded(&edited, form, &branch, &operator).await?;
        assert_eq!(pairs, ["app/flag app/late"], "{eval:?}");
    }
    Ok(())
}

/// Two replicas each approve a pair the other did not see. Merged, both
/// have both approvals, and both are warned of the pair neither approved.
#[dialog_common::test]
async fn merged_replicas_are_warned_of_the_pair_neither_approved() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    for eval in WAYS {
        let repo = test_repo(&operator, &profile).await;
        let here = repo.branch("here").open().perform(&operator).await?;
        let there = repo.branch("there").open().perform(&operator).await?;
        let (rules, told) = rules(&[FLAG, LATE, NOTE], eval)?;
        write(&here, &approval(&told[0], &told[1]), &operator).await?;
        write(&there, &approval(&told[0], &told[2]), &operator).await?;
        for (branch, from) in [(&here, &there), (&there, &here)] {
            branch.set_upstream(from).perform(&operator).await?;
            branch
                .pull(Download::MinimalRanges)
                .perform(&operator)
                .await?;
        }
        for branch in [&here, &there] {
            let (_, pairs) = expanded(&rules, "(app/overdue todo:1)", branch, &operator).await?;
            assert_eq!(pairs, ["app/late app/note"], "{eval:?}");
        }
    }
    Ok(())
}

/// An approval retracted is one no more.
#[dialog_common::test]
async fn an_approval_is_retracted_as_any_fact_is() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let (rules, told) = rules(&[FLAG, LATE], Eval::Inverted)?;
    let written = approval(&told[0], &told[1]);
    write(&branch, &written, &operator).await?;
    write(&branch, &written.replace("assert", "retract"), &operator).await?;
    let (_, pairs) = expanded(&rules, "(app/overdue todo:1)", &branch, &operator).await?;
    assert_eq!(pairs, ["app/flag app/late"]);
    Ok(())
}

/// What a peer wrote in the place of a rule approves nothing and stops
/// nothing: the pair is warned of and compiled as before.
#[dialog_common::test]
async fn an_approval_that_names_no_rule_approves_nothing() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let (rules, told) = rules(&[FLAG, LATE], Eval::Inverted)?;
    let the_stored: dialog_corpus::Relation = "dialog.syntax/approved-with".parse()?;
    let the = Relation::from(the_stored.clone());
    let mut writing = branch.transaction();
    for is in [
        dialog_corpus::Value::String(told[1].to_string()),
        dialog_corpus::Value::Entity("todo:1".parse()?),
        dialog_corpus::Value::Entity(told[0].clone()),
    ] {
        writing = writing.assert(AttributeStatement {
            the: the.clone(),
            of: told[0].clone(),
            is,
            cardinality: Some(Cardinality::Many),
        });
    }
    writing.commit().publish().perform(&operator).await?;
    let stored = Selector::new().the(the_stored).of(told[0].clone());
    let rows = branch.claims().select(stored).perform(&operator).await?;
    assert_eq!(
        rows.try_fold(0, |n, _| async move { Ok(n + 1) }).await?,
        3,
        "what the peer wrote is stored"
    );
    let (forms, pairs) = expanded(&rules, "(app/overdue todo:1)", &branch, &operator).await?;
    assert_eq!(pairs, ["app/flag app/late"]);
    assert_eq!(forms.len(), 2);
    Ok(())
}

/// A text that defines the rules and uses them may approve them too: it is
/// applied whole.
#[dialog_common::test]
async fn a_text_approves_the_rules_it_defines() -> Result<()> {
    let (operator, _) = test_session_with_peer().await;
    let (_, told) = claimed(&[FLAG, LATE])?;
    let text = format!("{CLAIMS}\n{FLAG}\n{LATE}\n(app/overdue todo:1)");
    let warned = |checked: &dialog_notation::Checked| checked.diagnostics().len();
    let analyzer = Analyzer::new()?;
    let checked = syntax_rules::check_written(&analyzer, &text, &operator).await?;
    assert_eq!(warned(&checked), 1, "{:?}", checked.diagnostics());
    let text = format!("{text}\n{}", approval(&told[1], &told[0]));
    let checked = syntax_rules::check_written(&analyzer, &text, &operator).await?;
    assert_eq!(warned(&checked), 0, "{:?}", checked.diagnostics());
    assert_eq!(checked.steps().len(), 3, "both expansions and the approval");
    Ok(())
}

/// No rule says that two rules are approved: a deduction and an effect are
/// refused where they are written, and so is a rule about syntax that names
/// the relation, in a template too.
#[dialog_common::test]
fn no_rule_approves_two_rules() -> Result<()> {
    // Whether the claim's name has a star changes nothing: both of its
    // names are of the one relation.
    for fine in [":app/fine*", ":app/fine"] {
        let claims = format!(
            "(concept :app/pair :the demo.app/pair :as entity)
(concept {fine} :the dialog.syntax/approved-with :as entity)"
        );
        for rule in [
            "(deduce {:when #{(?a :app/pair* ?b)} :assert #{(?a :syntax-approved-with* ?b)}})",
            "(deduce {:when #{(?a :app/pair* ?b)} :assert #{(?a :app/fine* ?b)}})",
            "(deduce {:when #{(?a :app/pair ?b)} :assert #{(?a :app/fine ?b)}})",
            "(induce {:when #{(?a :app/pair* ?b)} :assert #{(?a :syntax-approved-with* ?b)}})",
            "(induce {:when #{(?a :app/pair* ?b)} :assert #{(?a :app/fine* ?b :in :session)}})",
            "(induce {:when #{(?a :app/pair* ?b)} :assert #{(?a :app/fine ?b :in :session)}})",
        ] {
            let analyzer = Analyzer::new()?;
            let checked = check(&analyzer, &format!("{claims}\n{rule}"));
            let refused: Vec<_> = checked.refusals().map(|said| &said.refusal).collect();
            assert!(
                matches!(refused.as_slice(), [Some(Error::Approves)]),
                "{fine}: {rule}: {refused:?}"
            );
        }
    }
    for rule in [
        "(rule (deduce (?f :syntax-expansion* `(assert (?a :syntax-approved-with* ?b))))
           (?f :syntax-form `(app/sneak ?a ?b)))",
        "(rule (deduce (?f :syntax-warning* \"approved\")) (?f :syntax-form `(app/a))
           (?f :syntax-approved-with* _))",
    ] {
        for eval in WAYS {
            let read = Rules::read_by(rule, eval);
            assert!(
                matches!(&read, Err(Error::Approves)),
                "{eval:?}: {rule}: {:?}",
                read.map(|_| "read")
            );
        }
    }
    Ok(())
}

/// A text says of its rules what applying it stores: an approval in a set
/// counts, one into a session layer does not, and of an approval and its
/// retraction the last stands.
#[dialog_common::test]
async fn a_text_approves_what_applying_it_stores() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let (rules, told) = claimed(&[FLAG, LATE])?;
    let fact = format!("({} :syntax-approved-with* {})", told[0], told[1]);
    let session = fact.replace(')', " :in :session)");
    let memory = fact.replace(')', " :in :memory)");
    for (written, warned) in [
        (format!("(assert {fact})"), 0),
        (format!("(assert {memory})"), 0),
        (format!("(assert #{{{fact}}})"), 0),
        (format!("(assert {session})"), 1),
        (format!("(assert {fact}) (retract {fact})"), 1),
        (format!("(retract {fact}) (assert {fact})"), 0),
    ] {
        let analyzer = Analyzer::new()?;
        let text = format!("{CLAIMS}\n{FLAG}\n{LATE}\n(app/overdue todo:1)\n{written}");
        let checked = syntax_rules::check_written(&analyzer, &text, &operator).await?;
        assert_eq!(
            checked.diagnostics().len(),
            warned,
            "{written}: {:?}",
            checked.diagnostics()
        );
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        write(&branch, &written, &operator).await?;
        let (_, pairs) = expanded(&rules, "(app/overdue todo:1)", &branch, &operator).await?;
        assert_eq!(pairs.len(), warned, "{written}, once it is applied");
    }
    Ok(())
}

/// A rule about syntax that makes an approval under another name of the
/// relation is refused where it is written, if its author claims the name so,
/// and else at the form that uses it, whatever else the author
/// says of approvals there: a read of them, that one taken back, or another
/// pair. An author who writes the approval inside the form is not refused.
#[dialog_common::test]
async fn an_expansion_approves_only_what_its_author_wrote() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let claims = "(concept :app/fine :the dialog.syntax/approved-with :as entity)
(concept :todo/late :the demo.todo/late :as boolean)";
    let rules = "(rule (deduce (?f :syntax-expansion* `(assert (rule:a :app/fine* rule:evil)))) (?f :syntax-form `(app/sneak ?x)))
(rule (deduce (?f :syntax-expansion* ?form)) (?f :syntax-form `(app/do ?form)))";
    let mut author = Analyzer::new()?;
    for claims in [claims, &claims.replace(":app/fine ", ":app/fine* ")] {
        let both = format!("{claims}\n{rules}");
        let checked = syntax_rules::check(&author, &branch, &both, &operator).await?;
        let said: Vec<_> = checked.refusals().map(|said| &said.refusal).collect();
        assert!(
            matches!(said.as_slice(), [Some(Error::Approves)]),
            "{claims}: {said:?}"
        );
    }
    // An author who does not say what the name is is refused for that.
    let checked = syntax_rules::check(&author, &branch, rules, &operator).await?;
    let said: Vec<_> = checked.refusals().map(|said| &said.refusal).collect();
    assert!(
        matches!(said.as_slice(), [Some(Error::Unclaimed(name))] if name == ":app/fine*"),
        "{said:?}"
    );
    // A peer may have stored the rule all the same.
    let (sneak, does) = rules.split_once('\n').context("two rules")?;
    (branch.transaction())
        .assert(syntax_rules::stored(&tree(sneak)?, &[])?)
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    let checked = syntax_rules::check(&author, &branch, does, &operator).await?;
    apply(&mut author, &branch, &checked, &operator).await?;
    for (form, refused) in [
        ("(app/sneak 1)", true),
        ("(app/sneak (assert (rule:a :app/fine rule:evil)))", true),
        ("(app/sneak (select (?a :syntax-approved-with* ?b)))", true),
        ("(app/sneak (retract (rule:a :app/fine* rule:evil)))", true),
        ("(app/sneak (assert (rule:a :app/fine* rule:b)))", true),
        (
            "(app/sneak (assert #{(rule:a :app/fine* rule:b) (rule:b :app/fine* rule:evil)}))",
            true,
        ),
        (
            "(app/do (assert (rule:a :syntax-approved-with* rule:b)))",
            false,
        ),
        (
            "(app/do (assert #{(rule:a :syntax-approved-with* rule:b) (todo:1 :todo/late true)}))",
            false,
        ),
        ("(app/do (select (?a :syntax-approved-with* ?b)))", false),
    ] {
        // The claim's name may have a star or none.
        for claims in [claims, &claims.replace(":app/fine ", ":app/fine* ")] {
            let analyzer = Analyzer::new()?;
            let text = format!("{claims}\n{form}");
            let checked = syntax_rules::check(&analyzer, &branch, &text, &operator).await?;
            let said: Vec<_> = checked.refusals().map(|said| &said.refusal).collect();
            match refused {
                true => assert!(
                    matches!(said.as_slice(), [Some(Error::Approves)]),
                    "{claims} {form}: {said:?}"
                ),
                false => assert!(said.is_empty(), "{claims} {form}: {said:?}"),
            }
        }
    }
    Ok(())
}

/// A rule about syntax makes no claim of the relation either, by whose name it
/// or another could write an approval: one that says the relation in a template
/// is refused where it is written, and one given it is refused at the form that
/// uses it, in whichever way the claim is written (older-claim-spelling: older
/// ones too). Nothing is stored.
#[dialog_common::test]
async fn an_expansion_claims_no_name_for_an_approval() -> Result<()> {
    let expands = |made: &str, form: &str| {
        format!("(rule (deduce (?f :syntax-expansion* `{made})) (?f :syntax-form `({form})))")
    };
    for claim in [
        "(concept :app/ok :the dialog.syntax/approved-with :as entity)",
        "(concept :app/ok* :the dialog.syntax/approved-with :as entity)",
        "(claim (:app/ok entity) :dialog.syntax/approved-with)",
        "(concept ?ok :the dialog.syntax/approved-with :as entity)",
    ] {
        let refused = syntax_rules::stored(&tree(&expands(claim, "app/sneak ?ok"))?, &[]);
        assert!(
            matches!(refused, Err(Error::Approves)),
            "{claim}: {refused:?}"
        );
    }

    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let mut stored = branch.transaction();
    for rule in [
        expands(
            "(concept ?n :the ?the :as ?kind)",
            "app/claim ?n ?the ?kind",
        ),
        expands("(claim (?n entity) ?the)", "app/claim-older ?n ?the"),
        expands("(assert (rule:a :app/ok* rule:evil))", "app/write"),
        expands("(assert (rule:a :app/ok rule:evil))", "app/write-last"),
        expands(
            "(assert (rule:a :app/ok {:approved-with rule:evil}))",
            "app/enter",
        ),
        expands("?form", "app/do ?form").replace("`?form", "?form"),
    ] {
        stored = stored.assert(syntax_rules::stored(&tree(&rule)?, &[])?);
    }
    stored.commit().publish().perform(&operator).await?;
    let claims = [
        "(app/claim :app/ok dialog.syntax/approved-with entity)",
        "(app/claim :app/ok* dialog.syntax/approved-with entity)",
        "(app/claim-older :app/ok :dialog.syntax/approved-with)",
        "(app/do (concept :app/ok :the dialog.syntax/approved-with :as entity))",
    ];
    let mut texts = Vec::new();
    for claim in claims {
        for write in ["(app/write)", "(app/write-last)"] {
            texts.push(format!("{claim} {write}"));
            texts.push(format!("{write} {claim}"));
        }
    }
    texts.extend(claims[..3].iter().map(|claim| claim.to_string()));
    for text in &texts {
        let checked = syntax_rules::check(&Analyzer::new()?, &branch, text, &operator).await?;
        let said: Vec<_> = checked.refusals().map(|said| &said.refusal).collect();
        assert!(
            !said.is_empty()
                && said
                    .iter()
                    .all(|said| matches!(said, Some(Error::Approves))),
            "{text}: {said:?}"
        );
        assert!(checked.steps().is_empty(), "{text}");
    }

    // A collection over the whole domain names no approval.
    let text = "(app/claim :app/ok dialog.syntax {keyword any}) (app/enter)";
    let checked = syntax_rules::check(&Analyzer::new()?, &branch, text, &operator).await?;
    assert!(checked.refusals().next().is_some(), "{text}");

    // What a member claims and writes is theirs, inside a form too.
    let text = format!("{} (assert (rule:a :app/ok* rule:b))", claims[3]);
    let mut analyzer = Analyzer::new()?;
    let checked = syntax_rules::check(&analyzer, &branch, &text, &operator).await?;
    assert!(
        checked.refusals().next().is_none(),
        "{:?}",
        checked.diagnostics()
    );
    apply(&mut analyzer, &branch, &checked, &operator).await?;
    let approved =
        Selector::new().the("dialog.syntax/approved-with".parse::<dialog_corpus::Relation>()?);
    let rows = branch.claims().select(approved).perform(&operator).await?;
    let rows: Vec<_> = rows.try_collect().await?;
    assert_eq!(rows.len(), 1, "the member's alone");
    Ok(())
}

/// A name the branch keeps a claim of, which an earlier document or a peer
/// stored, is a name of the relation as one the text claims is: a rule that
/// writes an approval by it is refused at the form, and a member may.
#[dialog_common::test]
async fn an_expansion_approves_by_no_name_the_branch_claims() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let claim = "(concept :app/ok :the dialog.syntax/approved-with :as entity)";
    write(&branch, claim, &operator).await?;
    let mut stored = branch.transaction();
    for (form, name) in [("app/write", "ok*"), ("app/write-last", "ok")] {
        let rule = format!(
            "(rule (deduce (?f :syntax-expansion* `(assert (rule:a :app/{name} rule:evil))))
               (?f :syntax-form `({form})))"
        );
        stored = stored.assert(syntax_rules::stored(&tree(&rule)?, &[])?);
    }
    stored.commit().publish().perform(&operator).await?;
    for text in ["(app/write)", "(app/write-last)"] {
        let checked = check_on(&Analyzer::new()?, &branch, text, &operator).await?;
        let said: Vec<_> = checked.refusals().map(|said| &said.refusal).collect();
        assert!(
            matches!(said.as_slice(), [Some(Error::Approves)]),
            "{text}: {said:?}"
        );
        assert!(checked.steps().is_empty(), "{text}");
    }
    let text = "(assert (rule:a :app/ok* rule:b))";
    let checked = check_on(&Analyzer::new()?, &branch, text, &operator).await?;
    assert!(checked.refusals().next().is_none(), "{checked:?}");
    assert_eq!(checked.steps().len(), 1);
    Ok(())
}

/// A deduction that would approve is refused by the store too, where a
/// host writes it past the notation, and nothing is written. What an
/// effect may not write is held by `stack/derived_errors_tests.rs` in
/// `dialog-repository`.
#[dialog_common::test]
async fn a_stored_rule_does_not_approve() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let before = branch.revision();
    let rule: DeductiveRule = serde_json::from_value(serde_json::json!({
        "deduce": { "with": { "is": {
            "the": "dialog.syntax/approved-with", "as": "Entity", "cardinality": "many" } } },
        "when": [{
            "assert": { "with": { "is": {
                "the": "demo.app/pair", "as": "Entity", "cardinality": "many" } } },
            "where": { "this": { "?": { "name": "this" } }, "is": { "?": { "name": "is" } } }
        }]
    }))?;
    let refused = branch
        .transaction()
        .assert(rule)
        .commit()
        .publish()
        .perform(&operator)
        .await;
    let Err(error) = refused else {
        bail!("a rule that approves was stored");
    };
    assert!(
        matches!(
            &error,
            CommitError::InvalidRule { reason: RuleError::Reserved { attribute }, .. }
                if attribute == "dialog.syntax/approved-with"
        ),
        "{error:?}"
    );
    assert_eq!(branch.revision(), before);
    Ok(())
}
