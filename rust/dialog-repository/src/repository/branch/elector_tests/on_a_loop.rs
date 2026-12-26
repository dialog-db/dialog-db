//! A commit that puts an elector on a loop of rules is refused, whichever
//! of its rules was there first, and one that a pull closes is not.

use super::*;
use crate::{CommitError, RuleError};

/// `(?p :app/latest ?r)` where `(?p :app/shown ?r)`, no elector.
fn back() -> Result<DeductiveRule> {
    rule(
        json!({
            "attribute": { "the": LATEST, "cardinality": "one" },
            "of": variable("p"),
            "is": variable("r")
        }),
        vec![one(SHOWN, variable("r"))],
    )
}

/// [`shown`], reading what is elected by an attribute premise under
/// cardinality one: a read that only passes the value along.
fn passed() -> Result<DeductiveRule> {
    rule(
        json!({
            "attribute": { "the": SHOWN, "cardinality": "one" },
            "of": variable("p"),
            "is": variable("r")
        }),
        vec![json!({
            "assert": { "the": { "symbol:": LATEST }, "cardinality": "one" },
            "where": { "of": variable("p"), "is": variable("r") }
        })],
    )
}

/// `(?p :app/shown {:at ?t})` for each `p/dflt`, unless that is the record
/// elected: a reader that tests for what is elected.
fn unless() -> Result<DeductiveRule> {
    let descriptor: DeduceDescriptor = serde_json::from_value(json!({
        "deduce": [{
            "attribute": { "the": SHOWN, "cardinality": "one" },
            "of": variable("p"),
            "is": record("at", "t")
        }],
        "when": [each("p/dflt", "t")],
        "unless": [one(LATEST, record("at", "t"))]
    }))?;
    Ok(descriptor.compile()?)
}

/// The greatest of `e/at` elected, once `p/ready` is derived.
fn waiting_greatest() -> Result<DeductiveRule> {
    let rule = rule(
        json!({
            "attribute": { "the": LATEST, "cardinality": "one" },
            "of": variable("p"),
            "is": record("at", "t"),
            "elect": { "apply": "max", "member": "at" }
        }),
        vec![each("e/at", "t"), each("p/ready", "ready")],
    )?;
    Ok(rule.needing(vec!["p/ready".to_string()])?)
}

/// Every order of `items`.
pub(super) fn orders<T: Clone>(items: &[T]) -> Vec<Vec<T>> {
    if items.is_empty() {
        return vec![Vec::new()];
    }
    let mut every = Vec::new();
    for at in 0..items.len() {
        let mut rest = items.to_vec();
        let first = rest.remove(at);
        for mut order in orders(&rest) {
            order.insert(0, first.clone());
            every.push(order);
        }
    }
    every
}

/// Commit `rules` together.
async fn together<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    rules: &[DeductiveRule],
) -> Result<(), CommitError> {
    let mut transaction = branch.transaction();
    for rule in rules {
        transaction = transaction.assert(rule);
    }
    transaction.commit().publish().perform(session).await?;
    Ok(())
}

/// The rule a commit was refused for over the loop of [`LATEST`] and
/// [`SHOWN`].
fn refused_for(committed: &Result<(), CommitError>, why: &str) -> Entity {
    let on = |the: &str| -> Entity { format!("on:{the}").parse().expect("an entity") };
    match committed {
        Err(CommitError::InvalidRule {
            rule,
            reason:
                reason @ RuleError::ElectedRecursion {
                    relation, cycle, ..
                },
        }) => {
            assert_eq!(*relation, on(LATEST), "{why}");
            assert_eq!(*cycle, [on(LATEST), on(SHOWN)], "{why}");
            assert!(reason.to_string().contains("max or min"), "{why}: {reason}");
            rule.clone()
        }
        other => panic!("{why}: {other:?}"),
    }
}

/// The rules of a loop are refused at the one that closes it, in every
/// order and every split into commits, and at the same one of a commit of
/// them all. Without the elector, or without a rule of the loop, they land.
async fn refusing_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let mut branches = 0;
    let mut fresh = async || {
        branches += 1;
        let name = format!("b{branches}");
        repo.branch(name.as_str()).open().perform(session).await
    };
    for (kind, reader) in [
        ("reads", shown()?),
        ("passes", passed()?),
        ("tests", unless()?),
    ] {
        let elector = greatest()?;
        let rules = [elector.clone(), reader.clone(), back()?];
        let last = rules.iter().map(DeductiveRule::this).max();
        for order in orders(&rules) {
            for split in 0..rules.len() {
                let why = format!("{kind}, {split} first");
                let branch = fresh().await?;
                let (first, second) = order.split_at(split);
                together(&branch, session, first).await?;
                let head = branch.revision();
                let rule = refused_for(&together(&branch, session, second).await, &why);
                assert_eq!(branch.revision(), head, "{why}: nothing is written");
                assert_eq!(
                    Some(rule),
                    second.iter().map(DeductiveRule::this).max(),
                    "{why}: the one that closes it"
                );
                if split == 0 {
                    assert_eq!(second.iter().map(DeductiveRule::this).max(), last);
                }
            }
        }
        for without in 0..rules.len() {
            let mut rules = rules.to_vec();
            rules.remove(without);
            together(&fresh().await?, session, &rules).await?;
        }
    }
    for reader in [shown()?, passed()?] {
        let branch = fresh().await?;
        write(&branch, session, &FACTS).await?;
        together(&branch, session, &[latest("e/at", None)?, reader, back()?]).await?;
        assert_eq!(
            set_aside(&branch, session).await?,
            0,
            "a loop that elects nothing"
        );
    }
    Ok(())
}

/// A loop that two replicas close between them lands on neither's commit
/// and is refused by no pull: each sets the same rule aside. What it is
/// beside goes on: a rule apart lands, and so does one of the loop written
/// again. One more on the loop is refused, and lands once the elector is
/// retracted.
///
/// Whether `reader` reads what is elected through a concept or by an
/// attribute premise: a commit is refused for the relation the loop elects,
/// but the rule set aside is found by how each read is judged.
async fn meeting<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    reader: DeductiveRule,
) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let mine = repo.branch("mine").open().perform(session).await?;
    let theirs = repo.branch("theirs").open().perform(session).await?;
    write(&mine, session, &FACTS).await?;
    write(&theirs, session, &FACTS).await?;
    together(&mine, session, &[greatest()?, reader.clone()]).await?;
    together(&theirs, session, &[back()?]).await?;
    pull(&mine, &theirs, session).await?;
    pull(&theirs, &mine, session).await?;
    let gone = rules_set_aside(&mine, session).await?;
    assert_eq!(gone.len(), 1, "{gone:?}");
    assert_eq!(rules_set_aside(&theirs, session).await?, gone);

    let apart = rule(
        json!({
            "attribute": { "the": "app/apart", "cardinality": "many" },
            "of": variable("p"),
            "is": variable("t")
        }),
        vec![each("p/lo", "t")],
    )?;
    together(&mine, session, &[apart]).await?;
    together(&mine, session, &[greatest()?, reader.clone(), back()?]).await?;
    let more = rule(
        json!({
            "attribute": { "the": SHOWN, "cardinality": "one" },
            "of": variable("p"),
            "is": variable("r")
        }),
        vec![one(LATEST, variable("r")), each("p/lo", "t")],
    )?;
    let head = mine.revision();
    let refused = together(&mine, session, from_ref(&more)).await;
    assert_eq!(refused_for(&refused, "one more"), more.this());
    assert_eq!(mine.revision(), head, "nothing is written");
    mine.transaction()
        .retract(&greatest()?)
        .assert(&more)
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert_eq!(set_aside(&mine, session).await?, 0);
    Ok(())
}

async fn meeting_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    for reader in [shown()?, passed()?] {
        meeting(session, peer, reader).await?;
    }
    Ok(())
}

/// An elector that waits for a relation is on no loop until a rule derives
/// it: the commit of that rule is refused, for it, and lands with the
/// elector retracted.
async fn waiting_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let waiting = waiting_greatest()?;
    together(&branch, session, &[waiting.clone(), shown()?, back()?]).await?;
    let ready = rule(
        json!({
            "attribute": { "the": "p/ready", "cardinality": "many" },
            "of": variable("p"),
            "is": variable("t")
        }),
        vec![each("p/lo", "t")],
    )?;
    let head = branch.revision();
    let refused = together(&branch, session, from_ref(&ready)).await;
    assert_eq!(refused_for(&refused, "waiting"), ready.this());
    assert_eq!(branch.revision(), head, "nothing is written");
    branch
        .transaction()
        .retract(&waiting)
        .assert(&ready)
        .commit()
        .publish()
        .perform(session)
        .await?;
    Ok(())
}

/// An entry that elects over the cycle of another entry may be read by a
/// third: neither is on the cycle, so the reader is accepted and answers. A
/// rule that takes what is elected back into the cycle puts the elector on
/// it, and is refused.
async fn collection_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let text = |key: &str| json!({ "text:": key });
    ascending(&branch, session).await?;
    let mut rules = ascent()?.to_vec();
    rules.push(entry(text("b"), Some("max"), vec![best_of("p", "a")])?);
    together(&branch, session, &rules).await?;
    let reader = entry(text("c"), None, vec![best_of("p", "b")])?;
    together(&branch, session, from_ref(&reader)).await?;
    let closing = entry(text("a"), None, vec![best_of("p", "c")])?;
    let head = branch.revision();
    let refused = together(&branch, session, from_ref(&closing)).await;
    assert!(
        matches!(
            &refused,
            Err(CommitError::InvalidRule {
                rule,
                reason: RuleError::ElectedRecursion { .. }
            }) if *rule == closing.this()
        ),
        "{refused:?}"
    );
    assert_eq!(branch.revision(), head, "nothing is written");
    assert_eq!(set_aside(&branch, session).await?, 0);
    let sevens = vec![("p:1".to_string(), 7), ("p:2".to_string(), 7)];
    assert_eq!(entries(&branch, session, "b").await?, sevens);
    assert_eq!(entries(&branch, session, "c").await?, sevens);
    Ok(())
}

macro_rules! cases {
    ($provider:ident, $root:ident = $make:expr, $session:expr, {
        $($name:ident => $scenario:ident),* $(,)?
    }) => {
        mod $provider {
            use super::*;

            $(
                #[dialog_common::test]
                async fn $name() -> Result<()> {
                    let $root = $make;
                    let (session, peer) = $session;
                    $scenario(&session, &peer).await
                }
            )*
        }
    };
}

macro_rules! providers {
    ($cases:tt) => {
        // The volatile provider needs no root.
        cases!(volatile, _root = (), test_session_with_peer().await, $cases);

        // Native only: the filesystem provider is the native one. The web
        // run of the `volatile` cases pins the same scenarios there.
        #[cfg(not(target_arch = "wasm32"))]
        cases!(
            filesystem,
            root = tempfile::tempdir()?,
            filesystem_session_with_peer(root.path()).await?,
            $cases
        );
    };
}

providers!({
    it_refuses_an_elector_on_a_loop_in_every_order => refusing_scenario,
    it_sets_aside_a_loop_two_replicas_close => meeting_scenario,
    it_refuses_what_puts_a_waiting_elector_on_a_loop => waiting_scenario,
    it_refuses_what_takes_an_elected_entry_back_into_a_cycle => collection_scenario,
});
