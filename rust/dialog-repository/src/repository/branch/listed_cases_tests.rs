//! Relations that list their cases, `"as": ["state:open", "state:done"]`,
//! and the rules over them.
//!
//! A stored deduction does not say the cases of what it concludes: the claim
//! has them, and the concept the rule concludes, read back, has another
//! identity than the claim's. An effect says them, since a command is known by
//! its claim. What asks for a concept by its identity finds it either way.
//!
//! Run on the volatile and the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{
    Changes, Entity, Fact, Selector, Statement as _, Value, selector::Constrained,
};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::attribute::Declaration;
use dialog_query::migration::concept_identity_v1;
use dialog_query::query::Output as _;
use dialog_query::types::Any;
use dialog_query::{
    AttributeDescriptor, AttributeStatement, Cardinality, ConceptConclusion, ConceptDescriptor,
    ConceptQuery, DeductiveRule, InductiveRule, Parameters, Term,
};
#[cfg(not(target_arch = "wasm32"))]
use dialog_storage::provider::storage::NativeSpace;
use futures_util::TryStreamExt as _;
use serde_json::{Value as Json, json};

use crate::Branch;
#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};
use crate::rules::{Transient, source_attr};

/// The cases, least first, which is not the order of their names.
const CASES: [&str; 2] = ["state:open", "state:done"];

fn field(the: &str) -> Json {
    json!({ "the": the, "as": CASES })
}

fn concept(the: &str) -> Result<ConceptDescriptor> {
    Ok(serde_json::from_value(
        json!({ "with": { "state": field(the) } }),
    )?)
}

fn read(the: &str) -> Json {
    json!({
        "assert": { "with": { "state": field(the) } },
        "where": { "this": { "?": { "name": "this" } }, "state": { "?": { "name": "state" } } }
    })
}

/// Writes the case of `from` into `to`.
fn effect(from: &str, to: &str) -> Result<InductiveRule> {
    Ok(serde_json::from_value(json!({
        "assert!": { "with": { "state": field(to) } }, "when": [read(from)]
    }))?)
}

fn deduction(from: &str, to: &str) -> Result<DeductiveRule> {
    Ok(serde_json::from_value(json!({
        "deduce": { "with": { "state": field(to) } }, "when": [read(from)]
    }))?)
}

fn entity(is: &str) -> Value {
    Value::Entity(is.parse().expect("an entity"))
}

fn statement(
    the: &str,
    of: &str,
    is: Value,
    cardinality: Cardinality,
) -> Result<AttributeStatement> {
    Ok(AttributeStatement {
        the: the.parse()?,
        of: of.parse()?,
        is,
        cardinality: Some(cardinality),
    })
}

/// What `branch` stores under `the` of `of`.
async fn stored<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    the: &str,
    of: &str,
) -> Result<Vec<Value>> {
    let selector: Selector<Constrained> = Selector::new().of(of.parse()?).the(the.parse()?);
    let facts: Vec<Fact> = branch
        .claims()
        .select(selector)
        .to_owned()
        .perform(session)
        .await?
        .try_collect()
        .await?;
    Ok(facts.into_iter().map(|fact| fact.is).collect())
}

/// The rows `branch` answers of `the`, read with its cases listed or as any
/// entity.
async fn answers<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    the: &str,
    listed: bool,
) -> Result<Vec<String>> {
    let predicate: ConceptDescriptor = match listed {
        true => concept(the)?,
        false => {
            serde_json::from_value(json!({ "with": { "state": { "the": the, "as": "entity:" } } }))?
        }
    };
    let mut terms = Parameters::new();
    for name in ["this", "state"] {
        terms.insert(name.to_string(), Term::<Any>::var(name));
    }
    let rows: Vec<ConceptConclusion> = branch
        .select(ConceptQuery { predicate, terms })
        .perform(session)
        .try_vec()
        .await?;
    let mut rows: Vec<String> = rows
        .iter()
        .map(|row| Ok(format!("{} {}", row.entity(), row.get::<Entity>("state")?)))
        .collect::<Result<_>>()?;
    rows.sort();
    Ok(rows)
}

/// How the rules come to be on the branch.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Installed {
    /// Committed here.
    Here,
    /// Stored as 0.5.0 stored them, and moved by the upgrade.
    Upgraded,
}

/// Puts `rules` on `branch`, and the claim's own marker of `command`.
async fn install<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    installed: Installed,
    rules: Vec<InductiveRule>,
    command: &ConceptDescriptor,
) -> Result<()> {
    match installed {
        Installed::Here => {
            let mut transaction = branch.transaction().assert(Transient(command.this()));
            for rule in rules {
                transaction = transaction.assert(rule);
            }
            transaction.commit().publish().perform(session).await?;
        }
        Installed::Upgraded => {
            let mut changes = Changes::new();
            // A deduction that concludes the command's relation, stored first:
            // what it says no cases of moves no marker.
            let beside = deduction("user/other", "cmd.set/state")?;
            earlier(0, beside.encode())?.assert(&mut changes);
            for (at, rule) in rules.iter().enumerate() {
                earlier(at + 1, rule.encode())?.assert(&mut changes);
            }
            Transient(concept_identity_v1(command)).assert(&mut changes);
            arrive(branch, session, changes).await?;
            branch.refresh(session).await?;
            let upgraded = branch.migrate().perform(session).await?.rules;
            assert_eq!(upgraded.reinstalled.len(), rules.len() + 1, "{upgraded:?}");
        }
    }
    branch.refresh(session).await?;
    Ok(())
}

/// The fact an earlier release stored a rule's body as: under an entity that
/// is not its identity here.
fn earlier(at: usize, body: Vec<u8>) -> Result<AttributeStatement> {
    statement(
        &source_attr().to_string(),
        &format!("rule:1111111111111111111111111111111{}", at + 1),
        Value::Bytes(body),
        Cardinality::Many,
    )
}

/// Writes `is` under `the` of `of` in a commit of its own, stored or sent.
async fn writes<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    (the, of, is): (&str, &str, &str),
    sent: bool,
) -> Result<()> {
    let written = statement(the, of, entity(is), Cardinality::One)?;
    let transaction = match sent {
        true => branch.transaction().dispatch(written),
        false => branch.transaction().assert(written),
    };
    transaction.commit().publish().perform(session).await?;
    branch.refresh(session).await?;
    Ok(())
}

/// A command that lists its cases, issued by one effect or sent, is answered
/// by another, and is gone with its commit. A case the claim does not list
/// is carried as any other: the engine reads a listing as an order, and the
/// notation is what refuses the value.
async fn command_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    installed: Installed,
) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let rules = vec![
        effect("user/asked", "cmd.set/state")?,
        effect("cmd.set/state", "user/state")?,
    ];
    let command = concept("cmd.set/state")?;
    install(&branch, session, installed, rules, &command).await?;

    for (written, of, is, sent) in [
        ("user/asked", "id:a", "state:done", false),
        ("user/asked", "id:b", "state:later", false),
        ("cmd.set/state", "id:c", "state:open", true),
        ("cmd.set/state", "id:d", "state:later", true),
    ] {
        writes(&branch, session, (written, of, is), sent).await?;
        assert_eq!(
            stored(&branch, session, "user/state", of).await?,
            [entity(is)],
            "{installed:?}: {written} {is} of {of} is answered"
        );
        assert_eq!(
            stored(&branch, session, "cmd.set/state", of).await?,
            [],
            "{installed:?}: {written} {is} of {of} leaves no command behind"
        );
    }
    Ok(())
}

/// An effect that writes a command's relation as any entity, with no case
/// listed, writes another concept than the marked one: what it writes is
/// stored.
async fn plain_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    installed: Installed,
) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let plain: InductiveRule = serde_json::from_value(json!({
        "assert!": { "with": { "state": { "the": "cmd.set/state", "as": "entity:" } } },
        "when": [read("user/kept")]
    }))?;
    let rules = vec![effect("user/asked", "cmd.set/state")?, plain];
    let command = concept("cmd.set/state")?;
    install(&branch, session, installed, rules, &command).await?;
    writes(&branch, session, ("user/kept", "id:a", "state:done"), false).await?;
    assert_eq!(
        stored(&branch, session, "cmd.set/state", "id:a").await?,
        [entity("state:done")],
        "{installed:?}: nothing marks the concept it writes"
    );
    Ok(())
}

/// The claim a rule concludes into is as it was declared, its cases in their
/// order, however the rule came. The rule answers whoever reads the relation
/// by the claim or as any entity, a case the claim does not list too, and is
/// found by the claim to be uninstalled.
async fn claim_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    installed: Installed,
) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let rule = deduction("user/state", "seen/state")?;
    let claim = concept("seen/state")?;
    let (_, claimed) = claim.with().iter().next().expect("a field");
    let mut claimed = serde_json::to_value(claimed.descriptor())?;
    claimed["description"] = json!("How it stands.");
    let claimed: AttributeDescriptor = serde_json::from_value(claimed)?;
    let declaration = Declaration::of(&claimed)?;
    let mut changes = Changes::new();
    declaration.assert_into(&mut changes);
    for (of, is) in [("id:a", "state:done"), ("id:b", "state:later")] {
        statement("user/state", of, entity(is), Cardinality::One)?.assert(&mut changes);
    }
    if installed == Installed::Upgraded {
        earlier(0, rule.encode())?.assert(&mut changes);
    }
    arrive(&branch, session, changes).await?;
    branch.refresh(session).await?;
    match installed {
        Installed::Here => {
            let transaction = branch.transaction().assert(rule.clone());
            transaction.commit().publish().perform(session).await?;
        }
        Installed::Upgraded => {
            let upgraded = branch.migrate().perform(session).await?.rules;
            assert_eq!(upgraded.reinstalled.len(), 1, "{upgraded:?}");
        }
    }
    branch.refresh(session).await?;

    let of = declaration.entity().to_string();
    let mut held = Vec::new();
    for (the, _) in declaration.facts() {
        for is in stored(&branch, session, &the.to_string(), &of).await? {
            held.push((the.clone(), is));
        }
    }
    let read = Declaration::read(declaration.entity(), held.iter().map(|(the, is)| (the, is)))?;
    assert!(read.aside.is_empty(), "{installed:?}: {:?}", read.aside);
    assert_eq!(
        read.attribute.among(),
        CASES.map(entity),
        "{installed:?}: the claim lists its cases in their order"
    );
    assert_eq!(
        stored(&branch, session, "dialog.attribute/description", &of).await?,
        [Value::String("How it stands.".into())],
        "{installed:?}: the claim keeps its description"
    );
    for listed in [true, false] {
        assert_eq!(
            answers(&branch, session, "seen/state", listed).await?,
            ["id:a state:done", "id:b state:later"],
            "{installed:?}, read with its cases: {listed}"
        );
    }

    let transaction = branch.transaction().retract(rule);
    transaction.commit().publish().perform(session).await?;
    branch.refresh(session).await?;
    assert_eq!(
        answers(&branch, session, "seen/state", true).await?,
        Vec::<String>::new(),
        "{installed:?}: uninstalled by the rule that lists the cases"
    );
    Ok(())
}

/// Native only: the filesystem provider is the native one. In a browser each
/// test here runs its scenario on the volatile provider alone.
#[cfg(not(target_arch = "wasm32"))]
async fn filesystem() -> Result<(
    tempfile::TempDir,
    Peer<NativeSpace, Session>,
    Peer<NativeSpace>,
)> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    Ok((root, session, peer))
}

/// A command marked by the concept that lists its cases, as an app marks the
/// one it declares, is sent, issued and answered, and none of it is stored.
#[dialog_common::test]
async fn it_answers_a_command_marked_by_the_claim_that_lists_its_cases() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    command_scenario(&session, &peer, Installed::Here).await?;
    #[cfg(not(target_arch = "wasm32"))]
    {
        let (_root, session, peer) = filesystem().await?;
        command_scenario(&session, &peer, Installed::Here).await?;
    }
    Ok(())
}

/// So is one 0.5.0 stored, after the upgrade moved its marker.
#[dialog_common::test]
async fn it_answers_such_a_command_after_the_upgrade() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    command_scenario(&session, &peer, Installed::Upgraded).await?;
    #[cfg(not(target_arch = "wasm32"))]
    {
        let (_root, session, peer) = filesystem().await?;
        command_scenario(&session, &peer, Installed::Upgraded).await?;
    }
    Ok(())
}

/// The marker is of the concept that lists the cases: what an effect writes
/// of the same relation as any entity stays stored.
#[dialog_common::test]
async fn it_stores_what_an_effect_writes_of_the_relation_unmarked() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    plain_scenario(&session, &peer, Installed::Here).await?;
    #[cfg(not(target_arch = "wasm32"))]
    {
        let (_root, session, peer) = filesystem().await?;
        plain_scenario(&session, &peer, Installed::Here).await?;
    }
    Ok(())
}

/// And stays stored after the upgrade.
#[dialog_common::test]
async fn it_stores_it_after_the_upgrade() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    plain_scenario(&session, &peer, Installed::Upgraded).await?;
    #[cfg(not(target_arch = "wasm32"))]
    {
        let (_root, session, peer) = filesystem().await?;
        plain_scenario(&session, &peer, Installed::Upgraded).await?;
    }
    Ok(())
}

/// A rule installed here leaves the claim it concludes into as declared.
#[dialog_common::test]
async fn it_keeps_the_claim_that_lists_the_cases_beside_its_rule() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    claim_scenario(&session, &peer, Installed::Here).await?;
    #[cfg(not(target_arch = "wasm32"))]
    {
        let (_root, session, peer) = filesystem().await?;
        claim_scenario(&session, &peer, Installed::Here).await?;
    }
    Ok(())
}

/// And so does the upgrade that moves the rule.
#[dialog_common::test]
async fn it_keeps_the_claim_through_the_upgrade() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    claim_scenario(&session, &peer, Installed::Upgraded).await?;
    #[cfg(not(target_arch = "wasm32"))]
    {
        let (_root, session, peer) = filesystem().await?;
        claim_scenario(&session, &peer, Installed::Upgraded).await?;
    }
    Ok(())
}
