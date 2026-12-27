//! `Branch::upgrade_rules` moves rules and fires none of them for being
//! moved (#1676). A rule an earlier release stored fired there over what
//! was stored then; fired again by its move, it would write its own value
//! over one a person wrote since, withdraw what a person put back, or
//! count twice. What the rule has not met, a fact that arrived since this
//! replica last ran its rules, still fires it, once.
//!
//! Run on the volatile and the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{
    Cardinality, Changes, Entity, Fact, Instruction, Relation, Selector, Statement as _,
    Update as _, Value, selector::Constrained,
};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::migration::concept_identity_v1;
use dialog_query::rule::canonical::Label;
use dialog_query::rule::statement::{
    derives_entities, induces_attr, lasting_on_entities, lasting_reads_entities,
};
use dialog_query::{DeductiveRule, InductiveRule};
#[cfg(not(target_arch = "wasm32"))]
use dialog_storage::provider::storage::NativeSpace;
use futures_util::TryStreamExt as _;
use serde_json::{Value as Json, json};
use std::collections::BTreeSet;
#[cfg(not(target_arch = "wasm32"))]
use std::path::Path;

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};
use crate::repository::branch::upgrade::{Decoded, read_body};
use crate::rules::{derives_attr, on_attr, reads_attr, source_attr};
use crate::{Branch, Download};

/// The entity an earlier release stored a rule under: not its identity
/// here, so the rule is inert until the upgrade moves it.
const BEFORE: &str = "rule:11111111111111111111111111111111";

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn read(the: &str, kind: &str, field: &str, is: &str) -> Json {
    json!({
        "assert": { "with": { field: { "the": the, "as": kind } } },
        "where": { "this": var("this"), field: var(is) }
    })
}

/// Labels whoever has a name with it.
fn labels() -> Result<InductiveRule> {
    Ok(serde_json::from_value(json!({
        "assert!": { "with": { "label": { "the": "out/label", "as": "text:" } } },
        "when": [read("user/name", "text:", "name", "label")]
    }))?)
}

/// Says the name of whoever has one elsewhere.
fn shouts() -> Result<InductiveRule> {
    Ok(serde_json::from_value(json!({
        "assert!": { "with": { "shout": { "the": "out/shout", "as": "text:" } } },
        "when": [read("user/name", "text:", "name", "shout")]
    }))?)
}

/// Withdraws the nick of whoever has a name.
fn forgets() -> Result<InductiveRule> {
    Ok(serde_json::from_value(json!({
        "retract!": { "with": { "nick": { "the": "user/nick", "as": "text:" } } },
        "when": [
            read("user/name", "text:", "name", "name"),
            read("user/nick", "text:", "nick", "nick")
        ]
    }))?)
}

/// Adds one to the visits of whoever has a name, once for each name
/// written.
fn counts() -> Result<InductiveRule> {
    let rule: InductiveRule = serde_json::from_value(json!({
        "assert!": { "with": { "visits": { "the": "user/visits", "as": "natural:" } } },
        "when": [
            read("user/name", "text:", "name", "name"),
            read("user/visits", "natural:", "visits", "before"),
            {
                "assert": "math/sum",
                "where": { "of": var("before"), "with": { "natural:": 1 }, "is": var("visits") }
            }
        ]
    }))?;
    Ok(rule.labeled(Label {
        trigger: Some("user/name".into()),
    })?)
}

/// The rows an earlier release filed the rule `body` holds under, by which it
/// found what to run: the relations its concepts read, and those a deductive
/// one derives.
fn filed(body: &[u8]) -> Vec<(Relation, Entity)> {
    let under = |the: Relation, keys: BTreeSet<Entity>| {
        let rows = keys.into_iter().map(move |key| (the.clone(), key));
        rows.collect::<Vec<_>>()
    };
    match read_body(body) {
        Some(Decoded::Inductive(rule)) => {
            let head = concept_identity_v1(rule.conclusion());
            [
                under(on_attr(), lasting_on_entities(&rule)),
                vec![(induces_attr(), head)],
            ]
            .concat()
        }
        Some(Decoded::Deductive(rule)) => [
            under(reads_attr(), lasting_reads_entities(&rule)),
            under(derives_attr(), derives_entities(&rule)),
        ]
        .concat(),
        None => Vec::new(),
    }
}

/// `facts`, as another replica wrote them: no rule fires for them until a
/// commit here. The body of a rule comes with the rows it is filed under.
async fn arrived<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    facts: &[(&str, &str, Value)],
) -> Result<()> {
    let mut changes = Vec::new();
    for (the, of, is) in facts {
        let (the, of): (Relation, Entity) = (the.parse()?, of.parse()?);
        if let Value::Bytes(body) = is
            && the == source_attr()
        {
            for (the, key) in filed(body) {
                let (of, is) = (of.clone(), Value::Entity(key));
                changes.push(Instruction::Assert(Fact { the, of, is }, Cardinality::Many));
            }
        }
        let is = is.clone();
        changes.push(Instruction::Assert(Fact { the, of, is }, Cardinality::One));
    }
    arrive(branch, session, changes.into_iter().collect()).await?;
    branch.refresh(session).await?;
    Ok(())
}

/// Stores `rule` as an earlier release did, beside `facts`.
async fn stored<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    rule: &InductiveRule,
    facts: &[(&str, &str, Value)],
) -> Result<()> {
    let source = source_attr().to_string();
    let mut all = vec![(source.as_str(), BEFORE, Value::Bytes(rule.encode()))];
    all.extend(facts.iter().cloned());
    arrived(branch, session, &all).await
}

/// Writes one fact no rule reads, as any commit here would.
async fn commits<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    note: &str,
) -> Result<()> {
    branch
        .transaction()
        .assert(
            dialog_query::the!("plain/note")
                .of("id:note".parse::<Entity>()?)
                .is(note.to_string()),
        )
        .commit()
        .publish()
        .perform(session)
        .await?;
    branch.refresh(session).await?;
    Ok(())
}

async fn values<S: PeerSpace>(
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

async fn upgrades<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    rule: &InductiveRule,
) -> Result<()> {
    let upgraded = branch.upgrade_rules().perform(session).await?;
    assert_eq!(
        upgraded.reinstalled,
        vec![(BEFORE.parse()?, rule.this())],
        "{upgraded:?}"
    );
    branch.refresh(session).await?;
    Ok(())
}

/// Take `the` of each thing in `facts` away, as a peer's withdrawal arrives.
async fn withdraws<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    the: &str,
    facts: Vec<(String, Value)>,
) -> Result<()> {
    let retracts = facts.into_iter().map(|(of, is)| {
        Ok(Instruction::Retract(Fact {
            the: the.parse()?,
            of: of.parse()?,
            is,
        }))
    });
    let changes = retracts.collect::<Result<Changes>>()?;
    arrive(branch, session, changes).await?;
    branch.refresh(session).await?;
    Ok(())
}

fn text(is: &str) -> Value {
    Value::String(is.into())
}

fn natural(is: u128) -> Value {
    Value::UnsignedInt(is)
}

/// What a person wrote after the rule fired stands: a label edited, a
/// nick put back, a count that already counted the name.
async fn moved_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    for (rule, the, is) in [
        (labels()?, "out/label", text("Edited")),
        (forgets()?, "user/nick", text("back")),
        (counts()?, "user/visits", natural(1)),
    ] {
        let repo = test_repo(session, peer).await;
        let branch = repo.branch("main").open().perform(session).await?;
        let facts = [
            ("user/name", "id:ann", text("Ann")),
            (the, "id:ann", is.clone()),
        ];
        stored(&branch, session, &rule, &facts).await?;
        // The replica has run its rules over all of it.
        commits(&branch, session, "before").await?;

        upgrades(&branch, session, &rule).await?;
        assert_eq!(
            values(&branch, session, the, "id:ann").await?,
            vec![is.clone()],
            "{the}: the upgrade leaves it"
        );
        commits(&branch, session, "after").await?;
        assert_eq!(
            values(&branch, session, the, "id:ann").await?,
            vec![is],
            "{the}: and so does the commit after it"
        );
    }
    Ok(())
}

/// A name that arrived since this replica last ran its rules is met by
/// the moved rule, once; the name it had met is not met again.
async fn arrived_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    for (rule, the, held, fired) in [
        (labels()?, "out/label", text("Edited"), vec![text("Bob")]),
        (forgets()?, "user/nick", text("back"), vec![]),
        (counts()?, "user/visits", natural(1), vec![natural(2)]),
    ] {
        let repo = test_repo(session, peer).await;
        let branch = repo.branch("main").open().perform(session).await?;
        let facts = [
            ("user/name", "id:ann", text("Ann")),
            (the, "id:ann", held.clone()),
        ];
        stored(&branch, session, &rule, &facts).await?;
        commits(&branch, session, "before").await?;
        let late = [
            ("user/name", "id:bob", text("Bob")),
            (the, "id:bob", held.clone()),
        ];
        arrived(&branch, session, &late).await?;

        upgrades(&branch, session, &rule).await?;
        for after in ["the upgrade", "the commit after it"] {
            assert_eq!(
                values(&branch, session, the, "id:bob").await?,
                fired,
                "{the}: the name that arrived fired the rule once, after {after}"
            );
            assert_eq!(
                values(&branch, session, the, "id:ann").await?,
                vec![held.clone()],
                "{the}: the name it had met did not, after {after}"
            );
            commits(&branch, session, after).await?;
        }
    }
    Ok(())
}

/// A replica of its own, `other`, that pulls `main` and then writes, so
/// its rules run over what it pulled.
async fn pulls<S: PeerSpace>(
    session: &Peer<S, Session>,
    main: &Branch,
    other: &Branch,
    note: &str,
) -> Result<()> {
    other
        .pull(Download::MinimalRanges)
        .from(main)
        .perform(session)
        .await?;
    other.refresh(session).await?;
    commits(other, session, note).await
}

/// `main` with a rule stored as an earlier release did, whose value a
/// person then changed, and `other`, which holds the same and has run its
/// rules over it.
async fn both<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    rule: &InductiveRule,
    the: &str,
    is: &Value,
) -> Result<(Branch, Branch)> {
    let repo = test_repo(session, peer).await;
    let main = repo.branch("main").open().perform(session).await?;
    let facts = [
        ("user/name", "id:ann", text("Ann")),
        ("user/title", "id:ann", text("Dr")),
        (the, "id:ann", is.clone()),
    ];
    stored(&main, session, rule, &facts).await?;
    let other = repo.branch("other").open().perform(session).await?;
    pulls(session, &main, &other, "held before the upgrade").await?;
    Ok((main, other))
}

/// A peer that pulls an upgraded branch holds the moved rule and what was
/// stored, and its next commit fires the rule for neither; a name written
/// there fires it.
async fn pulled_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    for (rule, the, is, fired) in [
        (labels()?, "out/label", text("Edited"), vec![text("Bob")]),
        (forgets()?, "user/nick", text("back"), vec![]),
        (counts()?, "user/visits", natural(1), vec![natural(2)]),
    ] {
        let (main, other) = both(session, peer, &rule, the, &is).await?;
        upgrades(&main, session, &rule).await?;
        pulls(session, &main, &other, "pulled the upgrade").await?;
        assert_eq!(
            values(&other, session, the, "id:ann").await?,
            vec![is.clone()],
            "{the}: what the peer holds stands"
        );
        let bob: Entity = "id:bob".parse()?;
        arrived(&other, session, &[(the, "id:bob", is.clone())]).await?;
        other
            .transaction()
            .assert(
                dialog_query::the!("user/name")
                    .of(bob)
                    .is("Bob".to_string()),
            )
            .commit()
            .publish()
            .perform(session)
            .await?;
        other.refresh(session).await?;
        assert_eq!(
            values(&other, session, the, "id:bob").await?,
            fired,
            "{the}: the moved rule runs on the peer"
        );
    }
    Ok(())
}

/// A pull that brings the upgrade and a later edit of the rule brings
/// another rule, which is new to the peer and fires over what it holds.
async fn edited_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let rule = labels()?;
    let edited: InductiveRule = serde_json::from_value(json!({
        "assert!": { "with": { "label": { "the": "out/label", "as": "text:" } } },
        "when": [read("user/title", "text:", "title", "label")]
    }))?;
    let (main, other) = both(session, peer, &rule, "out/label", &text("Edited")).await?;
    upgrades(&main, session, &rule).await?;
    main.transaction()
        .retract(rule)
        .assert(edited)
        .commit()
        .publish()
        .perform(session)
        .await?;
    main.refresh(session).await?;
    pulls(session, &main, &other, "pulled both").await?;
    assert_eq!(
        values(&other, session, "out/label", "id:ann").await?,
        vec![text("Dr")],
        "an edited rule is a new one"
    );
    Ok(())
}

/// Two replicas that each upgrade and then sync hold one rule, which
/// neither fires for what it held.
async fn twice_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    for (rule, the, is) in [
        (labels()?, "out/label", text("Edited")),
        (forgets()?, "user/nick", text("back")),
        (counts()?, "user/visits", natural(1)),
    ] {
        let (main, other) = both(session, peer, &rule, the, &is).await?;
        upgrades(&main, session, &rule).await?;
        upgrades(&other, session, &rule).await?;
        pulls(session, &main, &other, "synced").await?;
        pulls(session, &other, &main, "synced back").await?;
        for branch in [&main, &other] {
            assert_eq!(
                values(branch, session, the, "id:ann").await?,
                vec![is.clone()],
                "{the}: what both hold stands"
            );
            assert_eq!(
                values(
                    branch,
                    session,
                    &source_attr().to_string(),
                    &rule.this().to_string()
                )
                .await?,
                vec![Value::Bytes(rule.encode())],
                "{the}: one body is left"
            );
            assert_eq!(
                values(branch, session, &source_attr().to_string(), BEFORE).await?,
                vec![],
                "{the}: and none where the rule was"
            );
        }
    }
    Ok(())
}

/// Two replicas that each install one rule and then sync fire it for
/// nothing either held: the rule arrives where it is held already.
async fn installed_twice_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let main = repo.branch("main").open().perform(session).await?;
    let facts = [
        ("user/name", "id:ann", text("Ann")),
        ("user/nick", "id:ann", text("annie")),
    ];
    arrived(&main, session, &facts).await?;
    let other = repo.branch("other").open().perform(session).await?;
    pulls(session, &main, &other, "held by both").await?;
    // Fires on a name alone, so a nick written later stands.
    let rule = forgets()?.labeled(Label {
        trigger: Some("user/name".into()),
    })?;
    for branch in [&main, &other] {
        branch
            .transaction()
            .assert(rule.clone())
            .commit()
            .publish()
            .perform(session)
            .await?;
        branch.refresh(session).await?;
        assert_eq!(
            values(branch, session, "user/nick", "id:ann").await?,
            vec![],
            "installed here, it fires over what holds"
        );
    }
    other
        .transaction()
        .assert(
            dialog_query::the!("user/nick")
                .of("id:ann".parse::<Entity>()?)
                .is("back".to_string()),
        )
        .commit()
        .publish()
        .perform(session)
        .await?;
    other.refresh(session).await?;
    pulls(session, &main, &other, "synced").await?;
    assert_eq!(
        values(&other, session, "user/nick", "id:ann").await?,
        vec![text("back")],
        "the nick put back stands"
    );
    Ok(())
}

/// A rule revoked here and then received again is new again: it fires over
/// what holds, as one never held does.
async fn revoked_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let main = repo.branch("main").open().perform(session).await?;
    let rule = forgets()?.labeled(Label {
        trigger: Some("user/name".into()),
    })?;
    arrived(&main, session, &[("user/name", "id:ann", text("Ann"))]).await?;
    main.transaction()
        .assert(rule.clone())
        .commit()
        .publish()
        .perform(session)
        .await?;
    main.refresh(session).await?;
    let other = repo.branch("other").open().perform(session).await?;
    pulls(session, &main, &other, "held by both").await?;
    other
        .transaction()
        .retract(rule.clone())
        .commit()
        .publish()
        .perform(session)
        .await?;
    other.refresh(session).await?;
    arrived(&other, session, &[("user/nick", "id:ann", text("back"))]).await?;
    commits(&other, session, "without the rule").await?;
    assert_eq!(
        values(&other, session, "user/nick", "id:ann").await?,
        vec![text("back")],
        "revoked, it does not fire"
    );
    let mut again = Changes::new();
    rule.assert(&mut again);
    arrive(&other, session, again).await?;
    other.refresh(session).await?;
    commits(&other, session, "received again").await?;
    assert_eq!(
        values(&other, session, "user/nick", "id:ann").await?,
        vec![],
        "received again, it fires over what holds"
    );
    Ok(())
}

/// A rule moved here, withdrawn after, by this replica or by a peer, and then
/// received again or installed again is new, as one never moved is: it fires
/// over everything that holds, not over what came since the earlier release
/// stopped.
async fn withdrawn_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let rule = labels()?;
    for (by_peer, received) in [(false, false), (false, true), (true, false), (true, true)] {
        let repo = test_repo(session, peer).await;
        let branch = repo.branch("main").open().perform(session).await?;
        let held = [
            ("user/name", "id:ann", text("Ann")),
            ("out/label", "id:ann", text("Edited")),
        ];
        stored(&branch, session, &rule, &held).await?;
        commits(&branch, session, "before").await?;
        upgrades(&branch, session, &rule).await?;
        writes(&branch, session, "user/name", "id:bob", text("Bob")).await?;
        writes(&branch, session, "out/label", "id:bob", text("Edited")).await?;

        if by_peer {
            let mut withdrawn = Changes::new();
            rule.clone().retract(&mut withdrawn);
            arrive(&branch, session, withdrawn).await?;
            branch.refresh(session).await?;
        } else {
            let withdrawn = branch.transaction().retract(rule.clone());
            withdrawn.commit().publish().perform(session).await?;
            branch.refresh(session).await?;
        }
        commits(&branch, session, "without the rule").await?;
        writes(&branch, session, "user/name", "id:cat", text("Cat")).await?;
        for (of, label) in [
            ("id:ann", vec![text("Edited")]),
            ("id:bob", vec![text("Edited")]),
            ("id:cat", vec![]),
        ] {
            let labels = values(&branch, session, "out/label", of).await?;
            assert_eq!(labels, label, "{of}: withdrawn, it does not fire");
        }

        if received {
            let mut again = Changes::new();
            rule.clone().assert(&mut again);
            arrive(&branch, session, again).await?;
            branch.refresh(session).await?;
            commits(&branch, session, "received again").await?;
        } else {
            let again = branch.transaction().assert(rule.clone());
            again.commit().publish().perform(session).await?;
            branch.refresh(session).await?;
        }
        for (of, name) in [("id:ann", "Ann"), ("id:bob", "Bob"), ("id:cat", "Cat")] {
            assert_eq!(
                values(&branch, session, "out/label", of).await?,
                [text(name)],
                "{of}: withdrawn by a peer {by_peer}, received {received}"
            );
        }
    }
    Ok(())
}

/// An application that installs its rules each time it starts installs them
/// again over an upgraded store: nothing fires, on the branch alone or through
/// a stack, and a name that comes after fires the rule once.
async fn started_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    for stacked in [false, true] {
        for (rule, the, held, fired) in [
            (labels()?, "out/label", text("Edited"), vec![text("Bob")]),
            (forgets()?, "user/nick", text("back"), vec![]),
            (counts()?, "user/visits", natural(1), vec![natural(2)]),
        ] {
            let repo = test_repo(session, peer).await;
            let branch = repo.branch("main").open().perform(session).await?;
            let facts = [
                ("user/name", "id:ann", text("Ann")),
                (the, "id:ann", held.clone()),
            ];
            stored(&branch, session, &rule, &facts).await?;
            commits(&branch, session, "before").await?;
            upgrades(&branch, session, &rule).await?;
            for start in ["first", "second"] {
                if stacked {
                    let stack = branch.stack().perform(session).await?;
                    let installs = stack.transaction().assert(rule.clone());
                    installs.commit().publish().perform(session).await?;
                } else {
                    let installs = branch.transaction().assert(rule.clone());
                    installs.commit().publish().perform(session).await?;
                }
                branch.refresh(session).await?;
                assert_eq!(
                    values(&branch, session, the, "id:ann").await?,
                    vec![held.clone()],
                    "{the}: the {start} start, stacked {stacked}"
                );
            }
            let late = [
                ("user/name", "id:bob", text("Bob")),
                (the, "id:bob", held.clone()),
            ];
            arrived(&branch, session, &late).await?;
            for note in ["after", "later"] {
                commits(&branch, session, note).await?;
                let bob = values(&branch, session, the, "id:bob").await?;
                assert_eq!(bob, fired, "{the}: a name that came {note}");
            }
        }
    }
    Ok(())
}

/// An application installs its rules at each start, and may do so before it
/// upgrades: what the earlier release ran a rule over, it has met, and the
/// upgrade after it changes nothing. A rule the store did not hold fires over
/// what holds.
async fn installed_before_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    for (stacked, meanwhile) in [(false, false), (false, true), (true, false), (true, true)] {
        for (rule, the, held, fired) in [
            (labels()?, "out/label", text("Edited"), vec![text("Bob")]),
            (forgets()?, "user/nick", text("back"), vec![]),
            (counts()?, "user/visits", natural(1), vec![natural(2)]),
        ] {
            let told = format!("{the}, stacked {stacked}, a commit between {meanwhile}");
            let repo = test_repo(session, peer).await;
            let branch = repo.branch("main").open().perform(session).await?;
            let facts = [
                ("user/name", "id:ann", text("Ann")),
                (the, "id:ann", held.clone()),
            ];
            stored(&branch, session, &rule, &facts).await?;
            if meanwhile {
                commits(&branch, session, "before").await?;
            }
            let install = async |rule: InductiveRule| -> Result<()> {
                if stacked {
                    let stack = branch.stack().perform(session).await?;
                    let installs = stack.transaction().assert(rule);
                    installs.commit().publish().perform(session).await?;
                } else {
                    let installs = branch.transaction().assert(rule);
                    installs.commit().publish().perform(session).await?;
                }
                branch.refresh(session).await?;
                Ok(())
            };
            for start in ["first", "second"] {
                install(rule.clone()).await?;
                let ann = values(&branch, session, the, "id:ann").await?;
                assert_eq!(ann, vec![held.clone()], "{told}: the {start} start");
            }
            let bob = [
                ("user/name", "id:bob", text("Bob")),
                (the, "id:bob", held.clone()),
            ];
            arrived(&branch, session, &bob).await?;
            commits(&branch, session, "after").await?;
            branch.upgrade_rules().perform(session).await?;
            branch.refresh(session).await?;
            for start in ["third", "fourth"] {
                install(rule.clone()).await?;
                let ann = values(&branch, session, the, "id:ann").await?;
                assert_eq!(ann, vec![held.clone()], "{told}: the {start} start");
                let bob = values(&branch, session, the, "id:bob").await?;
                assert_eq!(bob, fired, "{told}: a name that came, the {start} start");
            }
            install(shouts()?).await?;
            let new = values(&branch, session, "out/shout", "id:ann").await?;
            assert_eq!(new, vec![text("Ann")], "{told}: a rule of its own");
        }
    }
    Ok(())
}

/// A rule that came here in its old form, by a pull after this replica ran
/// its rules, was never run here: the upgrade installs it, and it fires over
/// what holds.
async fn never_run_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let rule = labels()?;
    let repo = test_repo(session, peer).await;
    let main = repo.branch("main").open().perform(session).await?;
    arrived(&main, session, &[("user/name", "id:ann", text("Ann"))]).await?;
    commits(&main, session, "before the rule").await?;
    stored(&main, session, &rule, &[]).await?;
    upgrades(&main, session, &rule).await?;
    commits(&main, session, "after").await?;
    assert_eq!(
        values(&main, session, "out/label", "id:ann").await?,
        vec![text("Ann")],
        "a rule never run here is new"
    );
    Ok(())
}

/// Writes `is` here, as a person would.
async fn writes<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    the: &str,
    of: &str,
    is: Value,
) -> Result<()> {
    let mut changes = Changes::new();
    changes.associate(the.parse()?, of.parse()?, is, Cardinality::One);
    branch
        .transaction()
        .assert(changes)
        .commit()
        .publish()
        .perform(session)
        .await?;
    branch.refresh(session).await?;
    Ok(())
}

/// What is written between this release opening the store and the upgrade
/// is met once: the rule is inert then, and the mark moves on without it.
/// What stood before is not met again.
async fn meanwhile_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    for (rule, the, is, fired) in [
        (labels()?, "out/label", text("Edited"), text("Bob")),
        (counts()?, "user/visits", natural(1), natural(2)),
    ] {
        let repo = test_repo(session, peer).await;
        let main = repo.branch("main").open().perform(session).await?;
        let facts = [
            ("user/name", "id:ann", text("Ann")),
            (the, "id:ann", is.clone()),
            (the, "id:bob", is.clone()),
        ];
        stored(&main, session, &rule, &facts).await?;
        commits(&main, session, "opened").await?;
        writes(&main, session, "user/name", "id:bob", text("Bob")).await?;
        commits(&main, session, "and another").await?;
        upgrades(&main, session, &rule).await?;
        for note in ["after", "after that"] {
            commits(&main, session, note).await?;
            assert_eq!(
                values(&main, session, the, "id:bob").await?,
                vec![fired.clone()],
                "{the}: met once, {note}"
            );
            assert_eq!(
                values(&main, session, the, "id:ann").await?,
                vec![is.clone()],
                "{the}: what stood before is not met again, {note}"
            );
        }
    }
    Ok(())
}

/// An upgrade ended after the head was published and before the mark moved
/// fires nothing at the next commit, neither for what the rule had met before
/// nor for what arrived since, which the upgrade itself ran it over.
async fn ended_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    for (rule, the, is, fired) in [
        (labels()?, "out/label", text("Edited"), text("Bob")),
        (counts()?, "user/visits", natural(1), natural(2)),
    ] {
        let repo = test_repo(session, peer).await;
        let main = repo.branch("main").open().perform(session).await?;
        let facts = [
            ("user/name", "id:ann", text("Ann")),
            (the, "id:ann", is.clone()),
        ];
        stored(&main, session, &rule, &facts).await?;
        commits(&main, session, "opened").await?;
        let mark = main.revision().expect("a revision");
        let late = [
            ("user/name", "id:bob", text("Bob")),
            (the, "id:bob", is.clone()),
        ];
        arrived(&main, session, &late).await?;
        upgrades(&main, session, &rule).await?;
        let cell = main.induction_cell();
        cell.resolve().perform(session).await?;
        cell.publish(mark).perform(session).await?;
        main.refresh(session).await?;
        for note in ["after", "again"] {
            commits(&main, session, note).await?;
            main.upgrade_rules().perform(session).await?;
            main.refresh(session).await?;
        }
        assert_eq!(
            values(&main, session, the, "id:ann").await?,
            vec![is.clone()],
            "{the}: what it had met is not met again"
        );
        assert_eq!(
            values(&main, session, the, "id:bob").await?,
            vec![fired],
            "{the}: nor what the upgrade had it run over"
        );
    }
    Ok(())
}

/// A writer that ended before its mark leaves the mark behind a head its rules
/// ran up to. A rule it moved is held at that head and not at the mark, and
/// moved again there, as a peer brought its old body back, it fires for nothing
/// it ran over before.
async fn ended_and_moved_again_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let rule = counts()?;
    let repo = test_repo(session, peer).await;
    let main = repo.branch("main").open().perform(session).await?;
    let visits = "user/visits";
    let facts = [
        ("user/name", "id:ann", text("Ann")),
        (visits, "id:ann", natural(1)),
    ];
    stored(&main, session, &rule, &facts).await?;
    commits(&main, session, "opened").await?;
    let mark = main.revision().expect("a revision");
    let late = [
        ("user/name", "id:bob", text("Bob")),
        (visits, "id:bob", natural(1)),
    ];
    arrived(&main, session, &late).await?;
    upgrades(&main, session, &rule).await?;
    let ends = async || -> Result<()> {
        let cell = main.induction_cell();
        cell.resolve().perform(session).await?;
        cell.publish(mark.clone()).perform(session).await?;
        main.refresh(session).await?;
        Ok(())
    };
    ends().await?;

    // A peer on the earlier release brings the old body back, and a commit
    // here that fires the rule goes on from it. What arrives moves the mark
    // to the head the rules ran up to, so it is put back by hand.
    let source = source_attr().to_string();
    let cat = [
        (source.as_str(), BEFORE, Value::Bytes(rule.encode())),
        ("user/name", "id:cat", text("Cat")),
        (visits, "id:cat", natural(1)),
    ];
    arrived(&main, session, &cat).await?;
    commits(&main, session, "between").await?;
    ends().await?;

    upgrades(&main, session, &rule).await?;
    commits(&main, session, "after").await?;
    for (of, is) in [("id:ann", 1), ("id:bob", 2), ("id:cat", 2)] {
        assert_eq!(
            values(&main, session, visits, of).await?,
            vec![natural(is)],
            "{of}"
        );
    }
    Ok(())
}

/// Three replicas that take the upgrade from one, or each upgrade first,
/// and push what they hold back: nothing fires, on any of them.
async fn three_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    for (rule, the, is) in [
        (labels()?, "out/label", text("Edited")),
        (counts()?, "user/visits", natural(1)),
        (forgets()?, "user/nick", text("back")),
    ] {
        for upgraded in 0..=3 {
            let repo = test_repo(session, peer).await;
            let main = repo.branch("main").open().perform(session).await?;
            let facts = [
                ("user/name", "id:ann", text("Ann")),
                (the, "id:ann", is.clone()),
            ];
            stored(&main, session, &rule, &facts).await?;
            commits(&main, session, "opened").await?;
            let mut others = Vec::new();
            for (at, name) in ["one", "two", "three"].into_iter().enumerate() {
                let other = repo.branch(name).open().perform(session).await?;
                other.set_upstream(&main).perform(session).await?;
                other.pull(Download::MinimalRanges).perform(session).await?;
                other.refresh(session).await?;
                commits(&other, session, name).await?;
                if at < upgraded {
                    upgrades(&other, session, &rule).await?;
                }
                others.push(other);
            }
            upgrades(&main, session, &rule).await?;
            for other in &others {
                other.pull(Download::MinimalRanges).perform(session).await?;
                other.refresh(session).await?;
                commits(other, session, "pulled").await?;
                other.push().perform(session).await?;
                main.refresh(session).await?;
                commits(&main, session, "pushed to").await?;
                for branch in [other, &main] {
                    assert_eq!(
                        values(branch, session, the, "id:ann").await?,
                        vec![is.clone()],
                        "{the}, {upgraded} upgraded first"
                    );
                }
            }
        }
    }
    Ok(())
}

/// Two replicas each move a rule that derives, and one that fires on what
/// it derives, and then sync: what both hold stands.
async fn derived_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let derives: DeductiveRule = serde_json::from_value(json!({
        "deduce": { "with": { "alias": { "the": "user/alias", "as": "text:" } } },
        "when": [read("user/name", "text:", "name", "alias")]
    }))?;
    let fires: InductiveRule = serde_json::from_value(json!({
        "assert!": { "with": { "label": { "the": "out/label", "as": "text:" } } },
        "when": [read("user/alias", "text:", "alias", "label")]
    }))?;
    const DERIVES: &str = "rule:22222222222222222222222222222222";
    let repo = test_repo(session, peer).await;
    let main = repo.branch("main").open().perform(session).await?;
    let source = source_attr().to_string();
    let facts = [
        (source.as_str(), DERIVES, Value::Bytes(derives.encode())),
        ("user/name", "id:ann", text("Ann")),
        ("out/label", "id:ann", text("Edited")),
    ];
    stored(&main, session, &fires, &facts).await?;
    let other = repo.branch("other").open().perform(session).await?;
    pulls(session, &main, &other, "held before the upgrade").await?;
    commits(&main, session, "opened").await?;
    for branch in [&main, &other] {
        let upgraded = branch.upgrade_rules().perform(session).await?;
        assert_eq!(upgraded.reinstalled.len(), 2, "{upgraded:?}");
        branch.refresh(session).await?;
        commits(branch, session, "after").await?;
        assert_eq!(
            values(branch, session, "out/label", "id:ann").await?,
            vec![text("Edited")],
            "the upgrade fires neither"
        );
    }
    pulls(session, &main, &other, "synced").await?;
    pulls(session, &other, &main, "synced back").await?;
    for branch in [&main, &other] {
        assert_eq!(
            values(branch, session, "out/label", "id:ann").await?,
            vec![text("Edited")],
            "nor does the sync"
        );
        writes(branch, session, "user/name", "id:bob", text("Bob")).await?;
        assert_eq!(
            values(branch, session, "out/label", "id:bob").await?,
            vec![text("Bob")],
            "both run"
        );
    }
    Ok(())
}

/// An application installs a rule that derives and one that fires on what it
/// derives, each by a commit of its own and in either order, before it
/// upgrades. The earlier release ran the two together, so neither order fires
/// one over what held then, and what came since fires it once both are here.
/// Where a name comes between them the effect meets what held as well, which
/// is not right yet (#2017) and not asserted.
async fn installed_apart_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    const DERIVES: &str = "rule:22222222222222222222222222222222";
    let derives: DeductiveRule = serde_json::from_value(json!({
        "deduce": { "with": { "alias": { "the": "user/alias", "as": "text:" } } },
        "when": [read("user/name", "text:", "name", "alias")]
    }))?;
    let fires: InductiveRule = serde_json::from_value(json!({
        "assert!": { "with": { "label": { "the": "out/label", "as": "text:" } } },
        "when": [read("user/alias", "text:", "alias", "label")]
    }))?;
    let source = source_attr().to_string();
    for case in 0..16 {
        let [stacked, meanwhile, effect_first, came] = [1, 2, 4, 8].map(|bit| case & bit != 0);
        let told = format!(
            "stacked {stacked}, a commit before {meanwhile}, the effect first {effect_first}, \
             a name between {came}"
        );
        let repo = test_repo(session, peer).await;
        let branch = repo.branch("main").open().perform(session).await?;
        let facts = [
            (source.as_str(), DERIVES, Value::Bytes(derives.encode())),
            ("user/name", "id:ann", text("Ann")),
            ("out/label", "id:ann", text("Edited")),
        ];
        stored(&branch, session, &fires, &facts).await?;
        if meanwhile {
            commits(&branch, session, "before").await?;
        }
        for effect in [effect_first, !effect_first] {
            let mut rule = Changes::new();
            match effect {
                true => fires.clone().assert(&mut rule),
                false => derives.clone().assert(&mut rule),
            }
            if stacked {
                let stack = branch.stack().perform(session).await?;
                let installs = stack.transaction().assert(rule);
                installs.commit().publish().perform(session).await?;
            } else {
                let installs = branch.transaction().assert(rule);
                installs.commit().publish().perform(session).await?;
            }
            branch.refresh(session).await?;
            if came && effect == effect_first {
                writes(&branch, session, "user/name", "id:bob", text("Bob")).await?;
            }
        }
        if !came {
            assert_eq!(
                values(&branch, session, "out/label", "id:ann").await?,
                vec![text("Edited")],
                "{told}: what the earlier release met"
            );
            writes(&branch, session, "user/name", "id:bob", text("Bob")).await?;
        }
        assert_eq!(
            values(&branch, session, "out/label", "id:bob").await?,
            vec![text("Bob")],
            "{told}: a name that came since"
        );
    }
    Ok(())
}

/// The smallest order that fired a rule twice: a peer on the earlier release
/// installs the rule again after the upgrade, and the upgrade runs again.
async fn again_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    for (rule, the, is) in [
        (labels()?, "out/label", text("Edited")),
        (counts()?, "user/visits", natural(1)),
        (forgets()?, "user/nick", text("back")),
    ] {
        for together in [false, true] {
            let (main, other) = both(session, peer, &rule, the, &is).await?;
            commits(&main, session, "opened").await?;
            upgrades(&main, session, &rule).await?;
            writes(&main, session, "user/name", "id:dan", text("Dan")).await?;
            arrived(&main, session, &[(the, "id:dan", is.clone())]).await?;
            if !together {
                pulls(session, &main, &other, "the moved rule alone").await?;
                arrived(&other, session, &[(the, "id:dan", is.clone())]).await?;
                commits(&other, session, "edited there").await?;
            }
            stored(&main, session, &rule, &[]).await?;
            // One pull brings the old body, with the moved rule or without.
            pulls(session, &main, &other, "the old rule came back").await?;
            for branch in [&main, &other] {
                upgrades(branch, session, &rule).await?;
                commits(branch, session, "after").await?;
                assert_eq!(
                    values(branch, session, the, "id:ann").await?,
                    vec![is.clone()],
                    "{the}, together: {together}: met before the upgrade"
                );
            }
            // Nothing says what `forgets` fires on, so it fires on the nick that
            // came after the name too, as on any other.
            let after = match the {
                "user/nick" => vec![],
                _ => vec![is.clone()],
            };
            for branch in [Some(&main), (!together).then_some(&other)]
                .into_iter()
                .flatten()
            {
                assert_eq!(
                    values(branch, session, the, "id:dan").await?,
                    after,
                    "{the}, together: {together}: met after it"
                );
            }
        }
    }
    Ok(())
}

/// Three replicas an earlier release wrote, in `orders` random orders of what
/// a fleet that upgrades one device at a time does: a name written, a pull
/// from another, the old rule installed again, an upgrade, a commit. On each
/// replica every name fires the rule once, and one the earlier release had
/// fired it for, never.
async fn orders_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    orders: u64,
) -> Result<()> {
    let rule = labels()?;
    for order in 1..=orders {
        let mut state = order.wrapping_mul(0x9E37_79B9_7F4A_7C15);
        let mut pick = |among: usize| {
            state ^= state >> 12;
            state ^= state << 25;
            state ^= state >> 27;
            (state.wrapping_mul(0x2545_F491_4F6C_DD1D) >> 33) as usize % among
        };
        let repo = test_repo(session, peer).await;
        let mut replicas = Vec::new();
        for name in ["one", "two", "three"] {
            replicas.push(repo.branch(name).open().perform(session).await?);
        }
        stored(
            &replicas[0],
            session,
            &rule,
            &[("user/name", "id:n0", text("n0"))],
        )
        .await?;
        for at in 1..replicas.len() {
            pulls(session, &replicas[0], &replicas[at], "held").await?;
        }
        commits(&replicas[0], session, "held").await?;
        let mut names = vec!["n0".to_string()];
        let mut fired = vec![vec![0]; replicas.len()];
        let mut said = Vec::new();
        for step in 0..26 {
            // It ends with each upgraded, and holding what the others wrote.
            let (at, does) = match step {
                0..16 => (pick(3), pick(5)),
                16..19 => (step - 16, 3),
                19..22 => (step - 19, 5),
                _ => (step % 3, 4),
            };
            let branch = &replicas[at];
            let from = (at + 1 + pick(2)) % 3;
            said.push((at, does, from));
            match does {
                0 => {
                    let name = format!("n{}", names.len());
                    let of = format!("id:{name}");
                    arrived(branch, session, &[("user/name", &of, text(&name))]).await?;
                    names.push(name);
                    fired.iter_mut().for_each(|fired| fired.push(0));
                }
                1 | 5 => {
                    let others = [from, 3 - at - from];
                    for from in others.into_iter().take(if does == 5 { 2 } else { 1 }) {
                        branch
                            .pull(Download::MinimalRanges)
                            .from(&replicas[from])
                            .perform(session)
                            .await?;
                        branch.refresh(session).await?;
                    }
                }
                2 => stored(branch, session, &rule, &[]).await?,
                _ => {}
            }
            // No label is left, so one that is there after the next commit was
            // written by the rule.
            let mut taken = Vec::new();
            for name in &names {
                let of = format!("id:{name}");
                for is in values(branch, session, "out/label", &of).await? {
                    taken.push((of.clone(), is));
                }
            }
            withdraws(branch, session, "out/label", taken).await?;
            match does {
                3 => {
                    branch.upgrade_rules().perform(session).await?;
                    branch.refresh(session).await?;
                }
                4 | 5 => commits(branch, session, &format!("step {step}")).await?,
                _ => continue,
            }
            for (name, fired) in names.iter().zip(&mut fired[at]) {
                let labels = values(branch, session, "out/label", &format!("id:{name}")).await?;
                if !labels.is_empty() {
                    assert_eq!(labels, [text(name)], "order {order}, {name} on {at}");
                    *fired += 1;
                }
                let most = usize::from(name != "n0");
                assert!(*fired <= most, "order {order}, {name} on {at}: {said:?}");
            }
        }
        for (at, branch) in replicas.iter().enumerate() {
            for (name, fired) in names.iter().zip(&fired[at]) {
                let of = format!("id:{name}");
                let holds = !values(branch, session, "user/name", &of).await?.is_empty();
                let once = usize::from(name != "n0" && holds);
                assert_eq!(*fired, once, "order {order}, {name} on {at}: {said:?}");
            }
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_fires_no_rule_an_older_peer_installed_again_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    Box::pin(again_scenario(&session, &peer)).await
}

/// The filesystem provider is native only: the volatile test above covers the
/// web.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_fires_no_rule_an_older_peer_installed_again_on_a_filesystem_branch() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(directory.path()).await?;
    Box::pin(again_scenario(&session, &peer)).await
}

#[dialog_common::test]
async fn it_fires_a_moved_rule_once_in_any_order_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    Box::pin(orders_scenario(&session, &peer, 40)).await
}

/// The filesystem provider is native only: the volatile test above covers the
/// web.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_fires_a_moved_rule_once_in_any_order_on_a_filesystem_branch() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(directory.path()).await?;
    Box::pin(orders_scenario(&session, &peer, 10)).await
}

#[dialog_common::test]
async fn it_fires_no_rule_for_moving_it_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    moved_scenario(&session, &peer).await
}

/// Native only: the filesystem provider is the native one. The web run of
/// `it_fires_no_rule_for_moving_it_on_a_volatile_branch` pins the same
/// scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_fires_no_rule_for_moving_it_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    moved_scenario(&session, &peer).await
}

#[dialog_common::test]
async fn it_fires_a_moved_rule_for_what_arrived_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    arrived_scenario(&session, &peer).await
}

/// Native only: the filesystem provider is the native one. The web run of
/// `it_fires_a_moved_rule_for_what_arrived_on_a_volatile_branch` pins the
/// same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_fires_a_moved_rule_for_what_arrived_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    arrived_scenario(&session, &peer).await
}

#[dialog_common::test]
async fn it_fires_no_moved_rule_on_a_peer_that_pulls_it_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    pulled_scenario(&session, &peer).await
}

/// Native only: the filesystem provider is the native one. The web run of
/// `it_fires_no_moved_rule_on_a_peer_that_pulls_it_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_fires_no_moved_rule_on_a_peer_that_pulls_it_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    pulled_scenario(&session, &peer).await
}

#[dialog_common::test]
async fn it_fires_a_rule_edited_after_the_upgrade_on_a_peer_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    edited_scenario(&session, &peer).await
}

/// Native only: the filesystem provider is the native one. The web run of
/// `it_fires_a_rule_edited_after_the_upgrade_on_a_peer_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_fires_a_rule_edited_after_the_upgrade_on_a_peer_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    edited_scenario(&session, &peer).await
}

#[dialog_common::test]
async fn it_fires_no_rule_two_replicas_each_moved_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    twice_scenario(&session, &peer).await
}

/// Native only: the filesystem provider is the native one. The web run of
/// `it_fires_no_rule_two_replicas_each_moved_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_fires_no_rule_two_replicas_each_moved_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    twice_scenario(&session, &peer).await
}

#[dialog_common::test]
async fn it_fires_no_rule_two_replicas_each_installed_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    installed_twice_scenario(&session, &peer).await
}

/// Native only: the filesystem provider is the native one. The web run of
/// `it_fires_no_rule_two_replicas_each_installed_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_fires_no_rule_two_replicas_each_installed_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    installed_twice_scenario(&session, &peer).await
}

#[dialog_common::test]
async fn it_fires_a_rule_revoked_and_received_again_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    revoked_scenario(&session, &peer).await
}

/// Native only: the filesystem provider is the native one. The web run of
/// `it_fires_a_rule_revoked_and_received_again_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_fires_a_rule_revoked_and_received_again_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    revoked_scenario(&session, &peer).await
}

#[dialog_common::test]
async fn it_fires_an_upgraded_rule_never_run_here_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    never_run_scenario(&session, &peer).await
}

/// Native only: the filesystem provider is the native one. The web run of
/// `it_fires_an_upgraded_rule_never_run_here_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_fires_an_upgraded_rule_never_run_here_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    never_run_scenario(&session, &peer).await
}

#[dialog_common::test]
async fn it_fires_a_moved_rule_for_what_was_written_before_the_upgrade_on_a_volatile_branch()
-> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    meanwhile_scenario(&session, &peer).await
}

/// Native only: the filesystem provider is the native one. The web run of
/// `it_fires_a_moved_rule_for_what_was_written_before_the_upgrade_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_fires_a_moved_rule_for_what_was_written_before_the_upgrade_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    meanwhile_scenario(&session, &peer).await
}

#[dialog_common::test]
async fn it_fires_no_rule_after_an_upgrade_ended_half_way_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    ended_scenario(&session, &peer).await
}

/// Native only: the filesystem provider is the native one. The web run of
/// `it_fires_no_rule_after_an_upgrade_ended_half_way_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_fires_no_rule_after_an_upgrade_ended_half_way_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    ended_scenario(&session, &peer).await
}

#[dialog_common::test]
async fn it_fires_no_rule_on_three_replicas_in_any_order_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    three_scenario(&session, &peer).await
}

/// Native only: the filesystem provider is the native one. The web run of
/// `it_fires_no_rule_on_three_replicas_in_any_order_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_fires_no_rule_on_three_replicas_in_any_order_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    three_scenario(&session, &peer).await
}

#[dialog_common::test]
async fn it_fires_no_rule_on_what_a_moved_one_derives_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    derived_scenario(&session, &peer).await
}

/// Native only: the filesystem provider is the native one. The web run of
/// `it_fires_no_rule_on_what_a_moved_one_derives_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_fires_no_rule_on_what_a_moved_one_derives_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    derived_scenario(&session, &peer).await
}

#[dialog_common::test]
async fn it_fires_a_moved_rule_withdrawn_and_back_over_what_holds_on_a_volatile_branch()
-> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    Box::pin(withdrawn_scenario(&session, &peer)).await
}

/// Native only: the filesystem provider is the native one. The web run of
/// `it_fires_a_moved_rule_withdrawn_and_back_over_what_holds_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_fires_a_moved_rule_withdrawn_and_back_over_what_holds_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    Box::pin(withdrawn_scenario(&session, &peer)).await
}

#[dialog_common::test]
async fn it_fires_no_rule_an_application_installs_before_the_upgrade_on_a_volatile_branch()
-> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    Box::pin(installed_before_scenario(&session, &peer)).await
}

/// Native only: the filesystem provider is the native one. The web run of
/// `it_fires_no_rule_an_application_installs_before_the_upgrade_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_fires_no_rule_an_application_installs_before_the_upgrade_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    Box::pin(installed_before_scenario(&session, &peer)).await
}

#[dialog_common::test]
async fn it_fires_no_rule_installed_apart_from_what_it_reads_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    Box::pin(installed_apart_scenario(&session, &peer)).await
}

/// Native only: the filesystem provider is the native one. The web run of
/// `it_fires_no_rule_installed_apart_from_what_it_reads_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_fires_no_rule_installed_apart_from_what_it_reads_on_a_filesystem_branch() -> Result<()>
{
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    Box::pin(installed_apart_scenario(&session, &peer)).await
}

#[dialog_common::test]
async fn it_fires_no_rule_an_application_installs_again_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    Box::pin(started_scenario(&session, &peer)).await
}

/// Native only: the filesystem provider is the native one. The web run of
/// `it_fires_no_rule_an_application_installs_again_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_fires_no_rule_an_application_installs_again_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    Box::pin(started_scenario(&session, &peer)).await
}

/// The replica 0.5.0 itself wrote (`transaction/fixtures/README.md`), opened
/// under `root`: its branch, and a session of its own peer.
///
/// Native only: it is a directory of the native filesystem provider. In the
/// browser a peer is kept in IndexedDB and OPFS, which no fixture is of.
#[cfg(not(target_arch = "wasm32"))]
async fn written_by_the_release_before(
    root: &Path,
) -> Result<(Branch, Peer<NativeSpace, Session>)> {
    use crate::RepositoryExt as _;
    use dialog_capability::Subject;
    use dialog_effects::storage::{Directory, Location};
    use dialog_peer::helpers::{test_grant, test_state, test_system};
    use dialog_storage::provider::storage::{CredentialStore, Storage};
    use dialog_varsig::Principal as _;
    use ruzstd::decoding::StreamingDecoder;
    use std::collections::BTreeMap;
    use std::{fs, io};

    let packed = include_bytes!("transaction/fixtures/v0.5.0-replica.json.zst");
    let mut unpacked = Vec::new();
    io::copy(&mut StreamingDecoder::new(&packed[..])?, &mut unpacked)?;
    let files: BTreeMap<String, String> = serde_json::from_slice(&unpacked)?;
    for (path, held) in files {
        let bytes: Vec<u8> = (0..held.len())
            .step_by(2)
            .map(|at| u8::from_str_radix(&held[at..at + 2], 16))
            .collect::<Result<_, _>>()?;
        // Its peer recorded the replica in the directory it was written in. By
        // a name it has no record of, it is looked for here.
        let path = match path.strip_prefix("replica/") {
            Some(path) => root.join("moved").join(path),
            None => root.join(path),
        };
        fs::create_dir_all(path.parent().expect("a file is in a directory"))?;
        fs::write(path, bytes)?;
    }
    let base = Directory::At(root.to_string_lossy().into_owned());
    let credential = dialog_peer::OpenCredential::open("peer")
        .at(base.clone())
        .perform(&CredentialStore::<NativeSpace>::default())
        .await?;
    let peer = Peer::new(credential.clone())
        .at(Location::new(base.clone(), "peer"))
        .with(Storage::<NativeSpace>::default().owned_by(test_system().await.did()))
        .space(test_state(&credential.did()))
        .grant(test_grant().await)
        .base(base)
        .await?;
    let session = peer
        .session(b"test")
        .space(peer.state())
        .allow(Subject::any())
        .await?;
    let repo = peer.space("moved").open().perform(&session).await?;
    let branch = repo.branch("main").open().perform(&session).await?;
    Ok((branch, session))
}

/// A replica 0.5.0 wrote is upgraded: what a person wrote after its rules
/// fired stands, and a name written on this release fires each rule once,
/// written before the upgrade or after it.
///
/// Native only, as the replica is. The web runs of the scenarios above pin
/// the same on a rule stored in an earlier release's form.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_fires_no_moved_rule_of_a_replica_the_release_before_wrote() -> Result<()> {
    for before in [false, true] {
        let root = tempfile::tempdir()?;
        let (branch, session) = written_by_the_release_before(root.path()).await?;
        let named = dialog_query::the!("user/name")
            .of("user:dan".parse::<Entity>()?)
            .is("Dan".to_string());
        if before {
            let write = branch.transaction().assert(named.clone());
            write.commit().publish().perform(&session).await?;
            branch.refresh(&session).await?;
        }
        let upgraded = branch.upgrade_rules().perform(&session).await?;
        assert_eq!(upgraded.reinstalled.len(), 5, "{upgraded:?}");
        branch.refresh(&session).await?;
        if !before {
            commits(&branch, &session, "upgraded").await?;
            assert_eq!(
                values(&branch, &session, "out/echo", "user:ann").await?,
                vec![text("Mine")],
                "what reads a moved deductive rule"
            );
            let write = branch.transaction().assert(named);
            write.commit().publish().perform(&session).await?;
            branch.refresh(&session).await?;
        }
        commits(&branch, &session, "after").await?;
        // A name that comes fires `echoes`, which reads a derived relation,
        // for every name, on 0.5.0 as here.
        for (the, ann) in [
            ("out/label", "Edited"),
            ("out/later", "Kept"),
            ("out/echo", "Ann"),
        ] {
            for (of, is) in [("user:ann", ann), ("user:bob", "Bob"), ("user:dan", "Dan")] {
                assert_eq!(
                    values(&branch, &session, the, of).await?,
                    vec![text(is)],
                    "{the} of {of}, a name written before the upgrade: {before}"
                );
            }
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_fires_no_rule_moved_again_after_a_writer_ended_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    ended_and_moved_again_scenario(&session, &peer).await
}

/// Native only: the filesystem provider is the native one. The web run of
/// `it_fires_no_rule_moved_again_after_a_writer_ended_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_fires_no_rule_moved_again_after_a_writer_ended_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    ended_and_moved_again_scenario(&session, &peer).await
}
