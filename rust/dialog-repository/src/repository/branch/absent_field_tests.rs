//! A rule concluding a field its body always leaves absent: `?v` read as a
//! natural and as a boolean, each where it may be missing, is there in no
//! row. It concludes its other fields and nothing for that one, and a read of
//! either relation answers (#1869), whoever wrote the rule.
//!
//! So does a rule concluding a field no premise names, which releases to 0.5
//! take and answer.
//!
//! A rule concluding a number its relation does not hold is no such rule: no
//! read of the relation can be made of it. It is refused as it compiles and as
//! it is committed, and one a peer wrote is set aside, with why, and fails no
//! read.
//!
//! A rule that is accepted answers as well once another derives a collection it
//! reads, which rebuilds it to read that one.

use anyhow::Result;
use dialog_corpus::{Cardinality, Changes, Entity, Statement as _, Update as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::concept::query::ConceptQuery;
use dialog_query::query::Output as _;
use dialog_query::rule::DeduceDescriptor;
use dialog_query::rule::body::WRITES_FORMAT;
use dialog_query::{DeductiveRule, Parameters, Term, TypeError};
use serde_json::{Value as Json, json};

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};
use crate::{Branch, CommitError, Entry, RuleError};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// What a read of `attribute`, of type `kind`, answers on `branch`: each
/// subject and value, sorted.
async fn answers<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    attribute: &str,
    kind: &str,
) -> Result<Vec<(Entity, Value)>> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("is".into(), Term::var("is"));
    let mut found: Vec<(Entity, Value)> = branch
        .query()
        .select(ConceptQuery {
            predicate: serde_json::from_value(json!({ "with": {
                "is": { "the": attribute, "as": kind, "cardinality": "many" }
            }}))?,
            terms,
        })
        .perform(session)
        .try_vec()
        .await?
        .iter()
        .filter_map(|row| Some((row.entity().clone(), row.source().value_of("is")?.clone())))
        .collect();
    found.sort_by_key(|(of, _)| of.to_string());
    Ok(found)
}

/// The title into `?text`, with `the` as `kind` into `named` beside it, which
/// may be missing.
fn titled(the: &str, kind: &str, named: &str) -> Json {
    json!({
        "assert": { "with": {
            "title": { "the": "doc/title", "as": "text:" },
            "v": { "the": the, "as": kind, "optional": true }
        } },
        "where": {
            "this": { "?": { "name": "this" } },
            "title": { "?": { "name": "text" } },
            "v": { "?": { "name": named } }
        }
    })
}

/// Each `when` that leaves `?v` absent in every row: read as two
/// types where either may be missing, and named by no premise.
fn leaving_absent() -> Vec<Vec<Json>> {
    let apart = |count: &str| {
        let count = titled("doc/count", count, "v");
        vec![count, titled("doc/done", "boolean:", "v")]
    };
    vec![
        apart("natural:"),
        apart("natural:8"),
        vec![titled("doc/count", "natural:", "other")],
    ]
}

async fn absent_field_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    when: Vec<Json>,
) -> Result<()> {
    let rule: DeductiveRule = serde_json::from_value(json!({
        "deduce": { "with": {
            "text": { "the": "out/text", "as": "text:" },
            "v": { "the": "out/v", "as": "text:", "optional": true }
        } },
        "when": when
    }))?;
    let beside: DeductiveRule = serde_json::from_value(json!({
        "deduce": { "with": { "is": { "the": "out/v", "as": "text:" } } },
        "when": [{
            "assert": { "with": { "is": { "the": "doc/title", "as": "text:" } } },
            "where": { "this": { "?": { "name": "this" } }, "is": { "?": { "name": "is" } } }
        }]
    }))?;

    let repo = test_repo(session, peer).await;
    let local = repo.branch("main").open().perform(session).await?;
    let written = dialog_query::the!("out/v")
        .of("doc:2".parse::<Entity>()?)
        .is("written".to_owned());
    let title = dialog_query::the!("doc/title")
        .of("doc:1".parse::<Entity>()?)
        .is("hello".to_owned());
    local
        .transaction()
        .assert(title)
        .assert(written)
        .commit()
        .publish()
        .perform(session)
        .await?;
    let remote = repo.branch("remote").open().perform(session).await?;
    let mut changes = Changes::new();
    (&rule).assert(&mut changes);
    (&beside).assert(&mut changes);
    arrive(&remote, session, changes).await?;
    local
        .pull(crate::Download::MinimalRanges)
        .from(&remote)
        .perform(session)
        .await?;

    let local = repo.branch("main").open().perform(session).await?;
    let row = |of: &str, is: &str| anyhow::Ok((of.parse::<Entity>()?, Value::String(is.into())));
    assert_eq!(
        answers(&local, session, "out/text", "text:").await?,
        vec![row("doc:1", "hello")?],
        "the rule concludes its other field"
    );
    assert_eq!(
        answers(&local, session, "out/v", "text:").await?,
        vec![row("doc:1", "hello")?, row("doc:2", "written")?],
        "the rule beside it answers, and the fact written there is read"
    );
    // The rule is sound, and is not set aside.
    for (diagnostic, kind) in [
        ("dialog.rule/invalid", "text:"),
        ("dialog.rule/error", "text:"),
        ("dialog.rule/quarantined", "entity:"),
    ] {
        assert_eq!(
            answers(&local, session, diagnostic, kind).await?,
            Vec::new(),
            "{diagnostic}"
        );
    }
    Ok(())
}

#[dialog_common::test]
async fn it_reads_beside_a_field_always_absent_on_a_volatile_branch() -> Result<()> {
    for when in leaving_absent() {
        let (session, peer) = test_session_with_peer().await;
        absent_field_scenario(&session, &peer, when).await?;
    }
    Ok(())
}

/// A browser has no filesystem: `it_reads_beside_a_field_always_absent_on_a_volatile_branch`
/// runs the same there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_beside_a_field_always_absent_on_a_filesystem_branch() -> Result<()> {
    for when in leaving_absent() {
        let root = tempfile::tempdir()?;
        let (session, peer) = filesystem_session_with_peer(root.path()).await?;
        absent_field_scenario(&session, &peer, when).await?;
    }
    Ok(())
}

/// A rule, and whether an error is what it is refused with.
type Misfit = (Json, fn(&TypeError) -> bool);

/// Rules of two writes of which the second can never be made: a number its
/// relation does not hold, an entry whose value, a number, is its key, and one
/// whose key is `true` (#2320).
fn misfits() -> [Misfit; 3] {
    let var = |name: &str| json!({ "?": { "name": name } });
    let text = json!({
        "attribute": { "the": "out/text", "as": "text:" }, "of": var("this"), "is": var("text")
    });
    let number = json!({
        "attribute": { "the": "out/v", "as": "natural:" }, "of": var("this"), "is": -4
    });
    let entry = json!({
        "attribute": {
            "the": { "domain": "out.v", "keyed": "dictionary" },
            "as": "natural:",
            "cardinality": "many"
        },
        "of": var("this"),
        "key": var("text"),
        "is": var("same")
    });
    let flagged = json!({
        "attribute": {
            "the": { "domain": "out.v", "keyed": "dictionary" }, "cardinality": "many"
        },
        "of": var("this"),
        "key": var("text"),
        "is": var("title")
    });
    // Read with no type: only the first write says it is text.
    let titled = json!({
        "assert": { "with": { "text": { "the": "doc/title" } } },
        "where": { "this": var("this"), "text": var("text") }
    });
    let tie = json!({ "assert": "==", "where": { "this": var("same"), "is": var("text") } });
    let read = json!({
        "assert": { "with": { "text": { "the": "doc/title" } } },
        "where": { "this": var("this"), "text": var("title") }
    });
    let constant = json!({ "assert": "==", "where": { "this": var("text"), "is": true } });
    [
        (
            json!({ "deduce": [text, number], "when": [titled] }),
            |error| matches!(error, TypeError::TypeInference { reason } if reason.contains("-4")),
        ),
        (
            json!({ "deduce": [text, entry], "when": [titled, tie] }),
            |error| matches!(error, TypeError::HeadField { field, .. } if field == "same/key"),
        ),
        (
            json!({ "deduce": [text, flagged], "when": [read, constant] }),
            |error| matches!(error, TypeError::HeadField { field, .. } if field == "title/key"),
        ),
    ]
}

async fn misfit_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    (misfit, refusal): Misfit,
) -> Result<()> {
    let titled = json!([{
        "assert": { "with": { "text": { "the": "doc/title", "as": "text:" } } },
        "where": { "this": { "?": { "name": "this" } }, "text": { "?": { "name": "text" } } }
    }]);
    let text = |the: &str| json!({ "the": the, "as": "text:" });
    let descriptor: DeduceDescriptor = serde_json::from_value(misfit.clone())?;
    let refused = descriptor.compile();
    assert!(
        matches!(&refused, Err(error) if refusal(error)),
        "{refused:?}"
    );

    // Its body as a writer that does not refuse it stores it.
    let rule: Entity = "rule:misfit".parse()?;
    let mut changes = Changes::new();
    let body = serde_ipld_dagcbor::to_vec(&json!({ "format": WRITES_FORMAT, "rule": misfit }))?;
    let mut fact = |the: &str, is: Value| -> Result<()> {
        changes.associate(the.parse()?, rule.clone(), is, Cardinality::Many);
        Ok(())
    };
    fact("dialog.rule/source", Value::Bytes(body))?;
    for on in ["on:out/text", "on:out/v"] {
        fact("dialog.rule/derives", Value::Entity(on.parse()?))?;
    }

    let repo = test_repo(session, peer).await;
    let local = repo.branch("main").open().perform(session).await?;
    let title = dialog_query::the!("doc/title")
        .of("doc:1".parse::<Entity>()?)
        .is("hello".to_owned());
    let mut transaction = local.transaction().assert(title);
    for the in ["out/text", "out/v"] {
        let beside: DeductiveRule = serde_json::from_value(json!({
            "deduce": { "with": { "text": text(the) } },
            "when": titled
        }))?;
        transaction = transaction.assert(beside);
    }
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
        "{refused:?}"
    );
    let local = repo.branch("main").open().perform(session).await?;
    assert_eq!(local.revision(), before, "a refused commit writes nothing");

    let remote = repo.branch("remote").open().perform(session).await?;
    arrive(&remote, session, changes).await?;
    local
        .pull(crate::Download::MinimalRanges)
        .from(&remote)
        .perform(session)
        .await?;
    let local = repo.branch("main").open().perform(session).await?;
    for the in ["out/text", "out/v", "doc/title"] {
        assert_eq!(
            answers(&local, session, the, "text:").await?,
            vec![("doc:1".parse()?, Value::String("hello".into()))],
            "{the}, by the rule beside it or as written"
        );
    }
    let said = answers(&local, session, "dialog.rule/error", "text:").await?;
    assert!(
        matches!(
            said.as_slice(),
            [(of, Value::String(why))] if *of == rule && why.starts_with("ill-typed")
        ),
        "{said:?}"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_sets_aside_a_rule_with_a_write_that_cannot_be_made_on_a_volatile_branch() -> Result<()>
{
    for misfit in misfits() {
        let (session, peer) = test_session_with_peer().await;
        misfit_scenario(&session, &peer, misfit).await?;
    }
    Ok(())
}

/// A browser has no filesystem: `it_sets_aside_a_rule_with_a_write_that_cannot_be_made_on_a_volatile_branch`
/// runs the same there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_sets_aside_a_rule_with_a_write_that_cannot_be_made_on_a_filesystem_branch() -> Result<()>
{
    for misfit in misfits() {
        let root = tempfile::tempdir()?;
        let (session, peer) = filesystem_session_with_peer(root.path()).await?;
        misfit_scenario(&session, &peer, misfit).await?;
    }
    Ok(())
}

/// The first rule reads an entry of the dictionary `doc.list` with no type,
/// where it may be missing, beside the same variable as an integer and as a
/// natural. The second derives entries of it, from a relation without facts,
/// and changes no answer.
///
/// Where the variable is `counted`, each read finds a `3`, which an integer
/// and a natural do not share where it may be missing: the rule concludes
/// nothing. Where it is not, the rule concludes the title.
async fn derived_entry_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    counted: bool,
) -> Result<()> {
    let var = |name: &str| json!({ "?": { "name": name } });
    let rule: DeductiveRule = serde_json::from_value(json!({
        "deduce": { "with": {
            "text": { "the": "out/text", "as": "text:" },
            "v": {
                "the": "out/v",
                "as": if counted { "integer:" } else { "text:" },
                "optional": true
            }
        } },
        "when": [
            {
                "assert": {
                    "the": { "symbol:": "doc.list/x" },
                    "optional": true,
                    "cardinality": "many"
                },
                "where": { "of": var("this"), "is": var("v") }
            },
            titled("doc/count", "integer:", "v"),
            titled("doc/size", "natural:", "v")
        ]
    }))?;
    let descriptor: DeduceDescriptor = serde_json::from_value(json!({
        "deduce": [{
            "attribute": {
                "the": { "domain": "doc.list", "keyed": "dictionary" },
                "cardinality": "many"
            },
            "of": var("this"),
            "key": "x",
            "is": var("is")
        }],
        "when": [{
            "assert": { "the": { "symbol:": "doc/other" }, "cardinality": "many" },
            "where": { "of": var("this"), "is": var("is") }
        }]
    }))?;
    let deriving = descriptor.compile()?;

    let repo = test_repo(session, peer).await;
    let local = repo.branch("main").open().perform(session).await?;
    let title = dialog_query::the!("doc/title")
        .of("doc:1".parse::<Entity>()?)
        .is("hello".to_owned());
    let mut transaction = local.transaction().assert(title).assert(rule);
    let mut hello = vec![("doc:1".parse::<Entity>()?, Value::String("hello".into()))];
    if counted {
        for the in [
            dialog_query::the!("doc.list/x"),
            dialog_query::the!("doc/count"),
            dialog_query::the!("doc/size"),
        ] {
            transaction = transaction.assert(the.of("doc:1".parse::<Entity>()?).is(3u128));
        }
        hello.clear();
    }
    transaction.commit().publish().perform(session).await?;
    let said = answers(&local, session, "out/text", "text:").await?;
    assert_eq!(said, hello, "before a rule derives the entry");

    let remote = repo.branch("remote").open().perform(session).await?;
    let mut changes = Changes::new();
    (&deriving).assert(&mut changes);
    arrive(&remote, session, changes).await?;
    local
        .pull(crate::Download::MinimalRanges)
        .from(&remote)
        .perform(session)
        .await?;
    let local = repo.branch("main").open().perform(session).await?;
    let said = answers(&local, session, "out/text", "text:").await?;
    assert_eq!(said, hello, "once a peer's rule derives it");
    let said = answers(&local, session, "dialog.rule/quarantined", "entity:").await?;
    assert_eq!(said, Vec::new());
    Ok(())
}

#[dialog_common::test]
async fn it_reads_a_rule_once_another_derives_an_entry_it_reads_on_a_volatile_branch() -> Result<()>
{
    for counted in [false, true] {
        let (session, peer) = test_session_with_peer().await;
        derived_entry_scenario(&session, &peer, counted).await?;
    }
    Ok(())
}

/// A browser has no filesystem:
/// `it_reads_a_rule_once_another_derives_an_entry_it_reads_on_a_volatile_branch`
/// runs the same there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_a_rule_once_another_derives_an_entry_it_reads_on_a_filesystem_branch()
-> Result<()> {
    for counted in [false, true] {
        let root = tempfile::tempdir()?;
        let (session, peer) = filesystem_session_with_peer(root.path()).await?;
        derived_entry_scenario(&session, &peer, counted).await?;
    }
    Ok(())
}

/// A rule of two writes over `doc/title` of `?p` and, where it may be missing,
/// `doc/a0`: its title into `out/f0`, and into `out/f1` of what `doc/a0` says,
/// tied to `to` by an `==`.
fn required_through_a_tie(to: &str) -> Result<DeductiveRule> {
    let var = |name: &str| json!({ "?": { "name": name } });
    let write = |the: &str, of: &str, is: &str| {
        json!({
            "attribute": { "the": the, "cardinality": "many" }, "of": var(of), "is": var(is)
        })
    };
    let descriptor: DeduceDescriptor = serde_json::from_value(json!({
        "deduce": [write("out/f0", "p", "t"), write("out/f1", "k", "p")],
        "when": [
            {
                "assert": { "the": { "symbol:": "doc/title" }, "cardinality": "many" },
                "where": { "of": var("p"), "is": var("t") }
            },
            {
                "assert": {
                    "the": { "symbol:": "doc/a0" }, "cardinality": "many", "optional": true
                },
                "where": { "of": var("p"), "is": var("k") }
            },
            { "assert": "==", "where": { "this": var("k"), "is": var(to) } }
        ]
    }))?;
    Ok(descriptor.compile()?)
}

/// A rule whose head requires a variable that an `==` ties is taken, and
/// concludes both its writes of the rows that hold the variable and neither of
/// the others. One whose heads a read cannot make, `headless`, is left out and
/// named by the read, which answers what the facts and the other rules say.
async fn tied_entity_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    to: &str,
    headless: bool,
) -> Result<()> {
    let rule = required_through_a_tie(to)?;
    let repo = test_repo(session, peer).await;
    let local = repo.branch("main").open().perform(session).await?;
    let remote = repo.branch("remote").open().perform(session).await?;
    let entity = |name: &str| name.parse::<Entity>();
    let text =
        |of: &str, is: &str| Ok::<_, anyhow::Error>((entity(of)?, Value::from(is.to_owned())));
    local
        .transaction()
        .assert(
            dialog_query::the!("doc/title")
                .of(entity("doc:1")?)
                .is("one".to_owned()),
        )
        .assert(
            dialog_query::the!("doc/title")
                .of(entity("doc:2")?)
                .is("two".to_owned()),
        )
        .assert(
            dialog_query::the!("doc/a0")
                .of(entity("doc:1")?)
                .is(entity("doc:9")?),
        )
        .assert(
            dialog_query::the!("out/f0")
                .of(entity("doc:3")?)
                .is("written".to_owned()),
        )
        .commit()
        .publish()
        .perform(session)
        .await?;
    // It comes from a peer: a read of it is not one the commit prepared.
    remote
        .transaction()
        .assert(rule.clone())
        .commit()
        .publish()
        .perform(session)
        .await?;
    local
        .pull(crate::Download::MinimalRanges)
        .from(&remote)
        .perform(session)
        .await?;
    let local = repo.branch("main").open().perform(session).await?;
    if headless {
        // No rule that compiles is known to have no heads, so the test says
        // that this one has none, before anything reads it.
        local.rule_cache().headless.lock().insert(rule.this());
    }
    for the in [
        "dialog.rule/error",
        "dialog.rule/invalid",
        "dialog.rule/quarantined",
    ] {
        assert_eq!(
            answers(&local, session, the, "text:").await?,
            vec![],
            "{the}"
        );
    }
    let (titled, of) = match headless {
        true => (vec![text("doc:3", "written")?], vec![]),
        false => (
            vec![text("doc:1", "one")?, text("doc:3", "written")?],
            vec![(entity("doc:9")?, Value::Entity(entity("doc:1")?))],
        ),
    };
    assert_eq!(answers(&local, session, "out/f0", "text:").await?, titled);
    assert_eq!(answers(&local, session, "out/f1", "entity:").await?, of);
    assert_eq!(
        answers(&local, session, "doc/title", "text:").await?,
        vec![text("doc:1", "one")?, text("doc:2", "two")?]
    );

    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("is".into(), Term::var("is"));
    let (_, report) = local
        .query()
        .select(ConceptQuery {
            predicate: serde_json::from_value(json!({ "with": {
                "is": { "the": "out/f0", "as": "text:", "cardinality": "many" }
            }}))?,
            terms,
        })
        .perform(session)
        .try_report()
        .await?;
    let named = report.entries().iter().any(|entry| {
        matches!(
            entry,
            Entry::RuleSkipped { rule: said, reason: RuleError::IllTyped { .. }, .. }
                if *said == rule.this()
        )
    });
    assert_eq!(named, headless, "{:?}", report.entries());
    Ok(())
}

#[dialog_common::test]
async fn it_requires_an_entity_through_a_tie_on_a_volatile_branch() -> Result<()> {
    for (to, headless) in [("k", false), ("m", false), ("k", true)] {
        let (session, peer) = test_session_with_peer().await;
        tied_entity_scenario(&session, &peer, to, headless).await?;
    }
    Ok(())
}

/// A browser has no filesystem:
/// `it_requires_an_entity_through_a_tie_on_a_volatile_branch` runs the same
/// there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_requires_an_entity_through_a_tie_on_a_filesystem_branch() -> Result<()> {
    for (to, headless) in [("k", false), ("m", false), ("k", true)] {
        let root = tempfile::tempdir()?;
        let (session, peer) = filesystem_session_with_peer(root.path()).await?;
        tied_entity_scenario(&session, &peer, to, headless).await?;
    }
    Ok(())
}
