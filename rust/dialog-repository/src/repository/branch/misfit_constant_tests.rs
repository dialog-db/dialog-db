//! A rule that concludes a constant its relation cannot hold (#1934).
//!
//! `"four"` into a natural, `4` into a text: no read by the relation's type
//! finds what such a rule concludes. It is refused where it is compiled and
//! where its body is committed, by a reason that names the constant and the
//! type. One a peer stored is set aside whole with that reason, and every other
//! rule and fact answers as before.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Cardinality, Changes, Entity, Update as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::query::Output as _;
use dialog_query::rule::body::WRITES_FORMAT;
use dialog_query::rule::write::{DeduceDescriptor, InduceDescriptor};
use dialog_query::types::Any;
use dialog_query::{
    ConceptConclusion, ConceptDescriptor, ConceptQuery, DeductiveRule, Parameters, Term, TypeError,
};
use serde_json::{Value as Json, json};

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};
use crate::{Branch, CommitError, RuleError};

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

/// A read of every title.
fn titled() -> Json {
    json!({
        "assert": { "with": { "title": { "the": "doc/title", "as": "text:" } } },
        "where": { "this": var("this"), "title": var("title") }
    })
}

/// A rule that concludes `is` into `out/k`, of `kind`, from every title: the
/// constant in what it concludes, and tied to the variable it concludes.
fn concluding(kind: &str, is: &Json) -> [Json; 2] {
    let attribute = json!({ "the": "out/k", "as": kind });
    [
        json!({
            "deduce": [{ "attribute": attribute, "of": var("this"), "is": is }],
            "when": [titled()]
        }),
        json!({
            "deduce": [{ "attribute": attribute, "of": var("this"), "is": var("k") }],
            "when": [titled(), { "assert": "==", "where": { "this": var("k"), "is": is } }]
        }),
    ]
}

/// The body `rule` as a writer that does not refuse it stores it, a rule
/// `named` that concludes into each of `derives`.
fn stored(named: &Entity, rule: &Json, derives: &[&str]) -> Result<Changes> {
    let body = json!({ "format": WRITES_FORMAT, "rule": rule });
    let mut changes = Changes::new();
    let source = Value::Bytes(serde_ipld_dagcbor::to_vec(&body)?);
    let mut say = |the: &str, is: Value| -> Result<()> {
        changes.associate(the.parse()?, named.clone(), is, Cardinality::Many);
        Ok(())
    };
    say("dialog.rule/source", source)?;
    for the in derives {
        let on = format!("on:{the}").parse()?;
        say("dialog.rule/derives", Value::Entity(on))?;
    }
    Ok(changes)
}

/// The values of `the` read as `kind`, or as whatever they are where that is
/// `any`, by the entity each is of.
async fn answers<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    the: &str,
    kind: &str,
) -> Result<Vec<(Entity, Value)>> {
    let predicate: ConceptDescriptor =
        serde_json::from_value(json!({ "with": { "is": match kind {
            "any" => json!({ "the": the }),
            kind => json!({ "the": the, "as": kind }),
        } } }))?;
    let mut terms = Parameters::new();
    for name in ["this", "is"] {
        terms.insert(name.to_string(), Term::<Any>::var(name));
    }
    let rows = branch
        .query()
        .select(ConceptQuery { predicate, terms })
        .perform(session)
        .try_vec()
        .await?;
    let row = |row: &ConceptConclusion| {
        Some((row.entity().clone(), row.source().value_of("is")?.clone()))
    };
    Ok(rows.iter().filter_map(row).collect())
}

async fn scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let cases = [
        ("natural:", json!("four"), "holds no \"four\""),
        ("text:", json!(4), "holds no 4"),
        ("entity:", json!("four"), "holds no \"four\""),
        ("natural:", json!(-4), "holds no -4"),
        ("natural:", json!(1.5), "holds no 1.5"),
    ];
    let rules = cases
        .iter()
        .flat_map(|(kind, is, why)| concluding(kind, is).map(|misfit| (*kind, misfit, *why)));
    for (at, (kind, misfit, why)) in rules.enumerate() {
        let descriptor: DeduceDescriptor = serde_json::from_value(misfit.clone())?;
        let refused = descriptor.compile();
        assert!(
            matches!(&refused, Err(TypeError::TypeInference { reason }) if reason.contains(why)),
            "{misfit}: {refused:?}"
        );

        // Its body as a writer that does not refuse it stores it.
        let rule: Entity = format!("rule:misfit-{at}").parse()?;
        let changes = stored(&rule, &misfit, &["out/k"])?;

        // Beside it, a title, a rule that relays it into the same relation,
        // and one of the relation's own kind stored there.
        let main = format!("main-{at}");
        let local = repo.branch(main.as_str()).open().perform(session).await?;
        let title = dialog_query::the!("doc/title")
            .of("doc:1".parse::<Entity>()?)
            .is("hello".to_owned());
        let beside: DeductiveRule = serde_json::from_value(json!({
            "deduce": { "with": { "title": { "the": "out/k", "as": "text:" } } },
            "when": [titled()]
        }))?;
        let transaction = local.transaction().assert(title).assert(beside);
        transaction.commit().publish().perform(session).await?;

        let before = local.revision();
        let refused = local
            .transaction()
            .assert(changes.clone())
            .commit()
            .publish()
            .perform(session)
            .await;
        assert!(
            matches!(
                &refused,
                Err(CommitError::InvalidRule { rule: said, reason: RuleError::IllTyped { .. } })
                    if *said == rule
            ),
            "{misfit}: {refused:?}"
        );
        let local = repo.branch(main.as_str()).open().perform(session).await?;
        assert_eq!(local.revision(), before, "a refused commit writes nothing");

        let remote = format!("remote-{at}");
        let remote = repo.branch(remote.as_str()).open().perform(session).await?;
        arrive(&remote, session, changes).await?;
        local
            .pull(crate::Download::MinimalRanges)
            .from(&remote)
            .perform(session)
            .await?;
        let local = repo.branch(main.as_str()).open().perform(session).await?;
        let hello = vec![("doc:1".parse()?, Value::String("hello".into()))];
        // A read of the relation that names no type would find the constant
        // too, were the rule not set aside.
        for (the, kind) in [("out/k", "text:"), ("out/k", "any"), ("doc/title", "text:")] {
            assert_eq!(
                answers(&local, session, the, kind).await?,
                hello,
                "{misfit}: {the} as {kind}"
            );
        }
        if kind != "text:" {
            assert_eq!(answers(&local, session, "out/k", kind).await?, []);
        }
        for (the, says) in [
            ("dialog.rule/error", "ill-typed"),
            ("dialog.rule/invalid", why),
        ] {
            let said = answers(&local, session, the, "text:").await?;
            assert!(
                matches!(
                    said.as_slice(),
                    [(of, Value::String(said))] if *of == rule && said.contains(says)
                ),
                "{misfit}, {the}: {said:?}"
            );
        }
    }
    Ok(())
}

/// A peer's rule of two conclusions, one of which holds its constant, is set
/// aside whole: a read of neither relation finds an answer of it, whether or
/// not it names a type. The part that fits, stored by itself, answers.
#[dialog_common::test]
async fn it_sets_aside_whole_a_rule_of_one_conclusion_that_fits() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let repo = test_repo(&session, &peer).await;
    let concludes = |the: &str, kind: &str, is: Json| json!({ "attribute": { "the": the, "as": kind }, "of": var("this"), "is": is });
    let tie =
        |name: &str, is: Json| json!({ "assert": "==", "where": { "this": var(name), "is": is } });
    let fits = concludes("out/fits", "natural:", json!(300));
    let whole = [
        json!({
            "deduce": [fits, concludes("out/k", "text:", json!(-4))],
            "when": [titled()]
        }),
        json!({
            "deduce": [
                concludes("out/fits", "natural:", var("y")),
                concludes("out/k", "text:", var("z"))
            ],
            "when": [titled(), tie("y", json!(300)), tie("z", json!(-4))]
        }),
    ];
    let split = json!({ "deduce": [fits], "when": [titled()] });
    let rule: Entity = "rule:theirs".parse()?;
    for (at, (theirs, answered)) in whole
        .iter()
        .map(|whole| (whole, false))
        .chain([(&split, true)])
        .enumerate()
    {
        let main = format!("main-{at}");
        let local = repo.branch(main.as_str()).open().perform(&session).await?;
        let title = dialog_query::the!("doc/title")
            .of("doc:1".parse::<Entity>()?)
            .is("hello".to_owned());
        let transaction = local.transaction().assert(title);
        transaction.commit().publish().perform(&session).await?;

        let derives: &[&str] = match answered {
            true => &["out/fits"],
            false => &["out/fits", "out/k"],
        };
        let remote = format!("remote-{at}");
        let remote = repo
            .branch(remote.as_str())
            .open()
            .perform(&session)
            .await?;
        arrive(&remote, &session, stored(&rule, theirs, derives)?).await?;
        local
            .pull(crate::Download::MinimalRanges)
            .from(&remote)
            .perform(&session)
            .await?;
        let local = repo.branch(main.as_str()).open().perform(&session).await?;

        let found = match answered {
            true => vec![("doc:1".parse()?, Value::UnsignedInt(300))],
            false => vec![],
        };
        for kind in ["natural:", "any"] {
            let read = answers(&local, &session, "out/fits", kind).await?;
            assert_eq!(read, found, "{theirs}, as {kind}");
        }
        for kind in ["text:", "integer:", "any"] {
            let read = answers(&local, &session, "out/k", kind).await?;
            assert_eq!(read, [], "{theirs}, as {kind}");
        }
        let said = answers(&local, &session, "dialog.rule/invalid", "text:").await?;
        match answered {
            true => assert_eq!(said, [], "{theirs}"),
            false => assert!(
                matches!(
                    said.as_slice(),
                    [(of, Value::String(said))] if *of == rule && said.contains("holds no -4")
                ),
                "{theirs}: {said:?}"
            ),
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_sets_aside_a_rule_of_a_constant_its_relation_cannot_hold_on_a_volatile_branch()
-> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    scenario(&session, &peer).await
}

/// A browser has no filesystem: `it_sets_aside_a_rule_of_a_constant_its_relation_cannot_hold_on_a_volatile_branch`
/// runs the same there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_sets_aside_a_rule_of_a_constant_its_relation_cannot_hold_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    scenario(&session, &peer).await
}

/// An effect that writes such a constant out is no such rule: what it writes
/// is a stored fact, as an author's own write of it is. A read of the
/// constant's own type finds it, and an effect that retracts it takes it out.
/// One that ties a variable to it wrote and retracted nothing, and is refused
/// as a deduction is.
#[dialog_common::test]
async fn it_writes_and_retracts_a_constant_of_another_kind_by_an_effect() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let repo = test_repo(&session, &peer).await;
    let four = (
        "natural:",
        json!("four"),
        "text:",
        Value::from("four".to_string()),
    );
    let below = ("natural:", json!(-4), "integer:", Value::SignedInt(-4));
    for (at, (kind, is, own, held)) in [four, below].into_iter().enumerate() {
        let branch = format!("main-{at}");
        let branch = repo
            .branch(branch.as_str())
            .open()
            .perform(&session)
            .await?;
        let [written, tied] = concluding(kind, &is);
        for writes in ["assert", "retract"] {
            let tied = json!({ "induce": { writes: tied["deduce"] }, "when": tied["when"] });
            let descriptor: InduceDescriptor = serde_json::from_value(tied)?;
            let refused = descriptor.compile();
            assert!(
                matches!(
                    &refused,
                    Err(TypeError::TypeInference { reason })
                        if reason.contains(&format!("which holds no {is}"))
                ),
                "{writes} {is}: {refused:?}"
            );

            // Each is woken by a title of its own.
            let mut premise = titled();
            premise["assert"]["with"]["title"]["the"] = json!(format!("doc/{writes}"));
            let effect = json!({ "induce": { writes: written["deduce"] }, "when": [premise] });
            let effect: InduceDescriptor = serde_json::from_value(effect)?;
            let transaction = branch.transaction().assert(effect.compile()?);
            transaction.commit().publish().perform(&session).await?;
        }
        for (wakes, found) in [
            ("doc/assert", vec![("doc:1".parse()?, held)]),
            ("doc/retract", vec![]),
        ] {
            let mut title = Changes::new();
            title.associate(
                wakes.parse()?,
                "doc:1".parse()?,
                Value::String("hello".into()),
                Cardinality::Many,
            );
            let transaction = branch.transaction().assert(title);
            transaction.commit().publish().perform(&session).await?;
            assert_eq!(
                answers(&branch, &session, "out/k", own).await?,
                found,
                "{wakes}"
            );
            assert_eq!(answers(&branch, &session, "out/k", kind).await?, []);
        }
    }
    Ok(())
}
