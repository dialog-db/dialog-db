//! When a layer exists, one test per row and edge of
//! `design/notation-integration.md` §2 "L0. What a layer is, and when it
//! exists", named after it; the spec's "L0 is pinned by" table maps each
//! to its test here.
//!
//! A session layer, `session:<name>`, and a channel, `channel:<name>`,
//! come to exist by their first write or when the host opens one from
//! Rust ([`Stack::session`], [`Stack::channel`]); in the same step the
//! stack writes the layer's discovery record into its own layer,
//! `(session:<name> dialog.layer/type session:)`, likewise `channel:`.
//! Before that a read of one reads as empty. A durable layer,
//! `memory:<name>`, exists only once declared. Run on the volatile and
//! the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::selector::Constrained;
use dialog_corpus::{
    Cardinality, Changes, Entity, Fact, Instruction, Selector, Statement as _, Update as _, Value,
};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::attribute::Relation as QueryRelation;
use dialog_query::query::Output as _;
use dialog_query::{AttributeQuery, InductiveRule, Term, the};
use futures_util::TryStreamExt as _;
use futures_util::stream;

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};
use crate::placement::{branch_revision_attr, branch_tree_attr, revision_entity, tree_value};
use crate::rules::error::set_aside_attr;
use crate::{
    Branch, CommitError, Ephemeral, LayerDeclaration, LayerType, Stack, layer_type_attr,
    session_layer,
};

/// `ui/selected` of every entity, read from `layer`.
fn flags_in(layer: Term<Entity>) -> AttributeQuery {
    AttributeQuery::from(
        Term::<QueryRelation>::from(QueryRelation::from(
            "ui/selected"
                .parse::<dialog_corpus::Relation>()
                .expect("a relation"),
        ))
        .of(Term::<Entity>::var("of"))
        .is(Term::<bool>::var("is")),
    )
    .with_layer(layer)
}

/// The discovery records, `dialog.layer/type` of every layer, read in
/// `session:` through the stack's query.
fn records_query() -> AttributeQuery {
    AttributeQuery::from(
        Term::<QueryRelation>::from(QueryRelation::from(layer_type_attr()))
            .of(Term::<Entity>::var("layer"))
            .is(Term::<Entity>::var("type")),
    )
    .with_layer(Term::from(session_layer()))
}

/// `ui/selected` of `doc`, true.
fn flag(doc: &Entity) -> impl dialog_corpus::Statement + use<> {
    the!("ui/selected").of(doc.clone()).is(true)
}

/// The entities `ui/selected` is read of through `stack` in `layer`,
/// sorted.
async fn flagged<S: PeerSpace>(
    stack: &Stack,
    env: &Peer<S, Session>,
    layer: Term<Entity>,
) -> Result<Vec<String>> {
    let claims: Vec<dialog_query::Claim> = stack
        .query()
        .select(flags_in(layer))
        .perform(env)
        .try_vec()
        .await?;
    let mut of: Vec<String> = claims.iter().map(|claim| claim.of.to_string()).collect();
    of.sort();
    Ok(of)
}

/// The layers a query of `dialog.layer/type` in `session:` through
/// `stack` lists, with the type each is recorded as, sorted.
async fn listed<S: PeerSpace>(stack: &Stack, env: &Peer<S, Session>) -> Result<Vec<String>> {
    let claims: Vec<dialog_query::Claim> = stack
        .query()
        .select(records_query())
        .perform(env)
        .try_vec()
        .await?;
    let mut rows: Vec<String> = claims
        .iter()
        .map(|claim| format!("{} {:?}", claim.of, claim.is))
        .collect();
    rows.sort();
    Ok(rows)
}

/// The stack's own layer, `session:`.
fn own(stack: &Stack) -> Ephemeral {
    stack
        .layer(&session_layer())
        .and_then(|layer| layer.ephemeral().cloned())
        .expect("every stack holds its own layer")
}

/// The records of `layer` the stack's own layer holds, as their type.
fn records_of(stack: &Stack, layer: &Entity) -> Vec<Value> {
    own(stack)
        .scan(&Selector::new().the(layer_type_attr()).of(layer.clone()))
        .into_iter()
        .map(|fact| fact.is)
        .collect()
}

/// The record a session layer carries.
fn session_type() -> Value {
    Value::Entity("session:".parse().expect("an entity"))
}

/// The record a channel carries.
fn channel_type() -> Value {
    Value::Entity("channel:".parse().expect("an entity"))
}

/// The facts of `the` on `of` committed to `branch`'s tree.
async fn committed<S: PeerSpace>(
    branch: &Branch,
    env: &Peer<S, Session>,
    the: &str,
    of: &Entity,
) -> Result<Vec<Fact>> {
    let selector: Selector<Constrained> = Selector::new()
        .of(of.clone())
        .the(the.parse::<dialog_corpus::Relation>()?);
    Ok(branch
        .claims()
        .select(selector)
        .to_owned()
        .perform(env)
        .await?
        .try_collect()
        .await?)
}

/// An inductive rule over `cmd.ping/target` whose head writes `log/seen`
/// into `layer`: a constant, or `?at`, which the command's
/// `cmd.ping/at` binds.
fn ping(layer: serde_json::Value) -> Result<InductiveRule> {
    Ok(serde_json::from_value(serde_json::json!({
        "assert!": { "with": { "seen": { "the": "log/seen", "as": "Entity", "in": layer } } },
        "when": [{
            "assert": {
                "with": {
                    "target": { "the": "cmd.ping/target", "as": "Entity" },
                    "at": { "the": "cmd.ping/at", "as": "Entity" }
                }
            },
            "where": {
                "this": { "?": { "name": "this" } },
                "target": { "?": { "name": "seen" } },
                "at": { "?": { "name": "at" } }
            }
        }]
    }))?)
}

/// A ping of `doc:t` naming `at`, through `stack`.
async fn ping_at<S: PeerSpace>(
    stack: &Stack,
    env: &Peer<S, Session>,
    command: &str,
    at: &Entity,
) -> Result<()> {
    let command: Entity = command.parse()?;
    stack
        .assert(
            the!("cmd.ping/target")
                .of(command.clone())
                .is("doc:t".parse::<Entity>()?),
        )
        .assert(the!("cmd.ping/at").of(command).is(at.clone()))
        .perform(env)
        .await?;
    Ok(())
}

/// Install `rule` in the primary of `branch`.
async fn install<S: PeerSpace>(
    branch: &Branch,
    env: &Peer<S, Session>,
    rule: InductiveRule,
) -> Result<()> {
    branch
        .transaction()
        .assert(rule)
        .commit()
        .publish()
        .perform(env)
        .await?;
    branch.refresh(env).await?;
    Ok(())
}

/// The reasons `session:` of `stack` gives under `dialog.rule/set-aside`
/// for `rule`.
fn set_aside_reasons(stack: &Stack, rule: &Entity) -> Vec<Value> {
    own(stack)
        .scan(&Selector::new().the(set_aside_attr()).of(rule.clone()))
        .into_iter()
        .map(|fact| fact.is)
        .collect()
}

/// L0 row `session:<name>`, "Read before it exists": reads as empty. A
/// select of a session layer nothing created answers nothing and makes
/// no layer; a subscription bound to it emits nothing, then emits the
/// write that creates the layer, with no resubscription.
async fn read_of_unknown_session_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    let stack = branch.stack().perform(operator).await?;
    let fresh: Entity = "session:fresh".parse()?;
    assert!(
        flagged(&stack, operator, Term::from(fresh.clone()))
            .await?
            .is_empty()
    );
    let mut bound = stack.subscription(flags_in(Term::from(fresh.clone())));
    bound.poll(operator).await?;
    assert!(bound.results().is_empty(), "{:?}", bound.results());
    assert!(stack.layer(&fresh).is_none(), "a read makes no layer");
    assert!(records_of(&stack, &fresh).is_empty(), "nor a record");

    let doc: Entity = "doc:1".parse()?;
    stack
        .assert(flag(&doc).at(fresh.clone()))
        .perform(operator)
        .await?;
    assert!(bound.poll(operator).await?.is_some(), "the write moved it");
    assert_eq!(bound.results().len(), 1, "{:?}", bound.results());
    Ok(())
}

/// L0 row `channel:<name>`, "Read before it exists": reads as empty. A
/// select of a channel nothing created answers nothing and makes no
/// channel, and a subscription on the layer records emits nothing; the
/// write that creates the channel makes the subscription emit its
/// record. A channel's rows live one tick: a select through the stack
/// reads none of them once the dispatch is done, and the channel's
/// outside end reads the write.
async fn read_of_unknown_channel_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    let stack = branch.stack().perform(operator).await?;
    let fresh: Entity = "channel:fresh".parse()?;
    assert!(
        flagged(&stack, operator, Term::from(fresh.clone()))
            .await?
            .is_empty()
    );
    let mut records = stack.subscription(records_query());
    records.poll(operator).await?;
    assert!(records.results().is_empty(), "{:?}", records.results());
    assert!(stack.layer(&fresh).is_none(), "a read makes no channel");

    let doc: Entity = "doc:1".parse()?;
    stack
        .assert(flag(&doc).at(fresh.clone()))
        .perform(operator)
        .await?;
    assert!(
        records.poll(operator).await?.is_some(),
        "the write moved it"
    );
    assert_eq!(
        records
            .results()
            .iter()
            .map(|claim| claim.of.to_string())
            .collect::<Vec<_>>(),
        vec![fresh.to_string()]
    );
    assert!(
        flagged(&stack, operator, Term::from(fresh.clone()))
            .await?
            .is_empty(),
        "the row lived one tick"
    );
    let mut arrived = stack
        .arrivals(&fresh, flags_in(Term::from(fresh.clone())))
        .expect("a channel");
    assert_eq!(arrived.poll(operator).await?.len(), 1, "its outside end");
    Ok(())
}

/// L0 row `session:<name>`, "Exists when: its first write", and the
/// discovery bullet: a direct write into a session layer nothing created
/// lands; after that same commit `session:` holds its record, a query
/// enumerating `dialog.layer/type` lists it, and a subscription on the
/// records reacts.
async fn write_creates_session_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    let stack = branch.stack().perform(operator).await?;
    let fresh: Entity = "session:fresh".parse()?;
    let mut records = stack.subscription(records_query());
    records.poll(operator).await?;
    assert!(records.results().is_empty());
    assert!(listed(&stack, operator).await?.is_empty());

    let doc: Entity = "doc:1".parse()?;
    stack
        .assert(flag(&doc).at(fresh.clone()))
        .perform(operator)
        .await?;
    assert_eq!(
        flagged(&stack, operator, Term::from(fresh.clone())).await?,
        vec![doc.to_string()],
        "the write landed"
    );
    assert_eq!(records_of(&stack, &fresh), vec![session_type()]);
    assert_eq!(
        listed(&stack, operator).await?,
        vec![format!("{fresh} {:?}", session_type())]
    );
    assert!(records.poll(operator).await?.is_some(), "the records moved");
    assert_eq!(records.results().len(), 1, "{:?}", records.results());
    Ok(())
}

/// L0 row `channel:<name>`, "Exists when: its first write", and the
/// discovery bullet: a direct write into a channel nothing created
/// creates it and records it, as for a session layer. The record outlives
/// the tick: the channel's rows live one tick, the channel itself as
/// long as the stack, and so does its record.
async fn write_creates_channel_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    let stack = branch.stack().perform(operator).await?;
    let fresh: Entity = "channel:fresh".parse()?;
    let mut records = stack.subscription(records_query());
    records.poll(operator).await?;

    let doc: Entity = "doc:1".parse()?;
    stack
        .assert(flag(&doc).at(fresh.clone()))
        .perform(operator)
        .await?;
    assert!(stack.layers().contains(&fresh), "{:?}", stack.layers());
    assert_eq!(records_of(&stack, &fresh), vec![channel_type()]);
    assert_eq!(
        listed(&stack, operator).await?,
        vec![format!("{fresh} {:?}", channel_type())]
    );
    assert!(records.poll(operator).await?.is_some(), "the records moved");

    // A later tick, the first one's rows gone.
    stack
        .assert(flag(&doc).at(session_layer()))
        .perform(operator)
        .await?;
    assert!(stack.layers().contains(&fresh), "the channel stays");
    assert_eq!(
        records_of(&stack, &fresh),
        vec![channel_type()],
        "and its record with it"
    );
    Ok(())
}

/// L0 rows `session:<name>` and `channel:<name>`, "Write before it
/// exists: creates it", by a rule: a head naming an unknown session layer
/// by a constant, and one naming its layer by a variable the body binds
/// from data to an unknown session layer or channel, each create the
/// layer and its record.
async fn rule_write_creates_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    let made: Entity = "session:made".parse()?;
    install(&branch, operator, ping(serde_json::json!("session:made"))?).await?;
    install(
        &branch,
        operator,
        ping(serde_json::json!({ "?": { "name": "at" } }))?,
    )
    .await?;
    let stack = branch.stack().perform(operator).await?;

    ping_at(&stack, operator, "cmd:1", &"memory:".parse()?).await?;
    assert!(stack.layers().contains(&made), "{:?}", stack.layers());
    assert_eq!(records_of(&stack, &made), vec![session_type()]);

    for (command, routed, kind) in [
        ("cmd:2", "session:routed", session_type()),
        ("cmd:3", "channel:routed", channel_type()),
    ] {
        let routed: Entity = routed.parse()?;
        ping_at(&stack, operator, command, &routed).await?;
        assert!(stack.layers().contains(&routed), "{routed}");
        assert_eq!(records_of(&stack, &routed), vec![kind], "{routed}");
    }
    Ok(())
}

/// L0, the discovery bullet: two writes into one unknown session layer
/// and two into one unknown channel, in one commit, create one layer
/// each and one record each.
async fn two_writes_one_record_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    let stack = branch.stack().perform(operator).await?;
    let (twice, also): (Entity, Entity) = ("session:twice".parse()?, "channel:twice".parse()?);
    let (one, two): (Entity, Entity) = ("doc:1".parse()?, "doc:2".parse()?);
    stack
        .assert(flag(&one).at(twice.clone()))
        .assert(flag(&two).at(twice.clone()))
        .assert(flag(&one).at(also.clone()))
        .assert(flag(&two).at(also.clone()))
        .perform(operator)
        .await?;
    for layer in [&twice, &also] {
        assert_eq!(
            stack.layers().iter().filter(|held| *held == layer).count(),
            1,
            "{layer}: {:?}",
            stack.layers()
        );
        assert_eq!(records_of(&stack, layer).len(), 1, "{layer}");
    }
    assert_eq!(listed(&stack, operator).await?.len(), 2);
    Ok(())
}

/// L0, "Write before it exists: creates it", for a retraction (worker
/// call, 2026-12-13, to confirm): a retraction is a write, so one naming
/// a session layer or a channel nothing created creates it and its
/// record, and the layer reads as empty.
async fn retraction_creates_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    let stack = branch.stack().perform(operator).await?;
    let doc: Entity = "doc:1".parse()?;
    for (name, kind) in [
        ("session:gone", session_type()),
        ("channel:gone", channel_type()),
    ] {
        let layer: Entity = name.parse()?;
        let mut retraction = Changes::new();
        flag(&doc).at(layer.clone()).retract(&mut retraction);
        stack.assert(retraction).perform(operator).await?;
        assert!(stack.layers().contains(&layer), "{name} was created");
        assert_eq!(records_of(&stack, &layer), vec![kind], "{name}");
        assert!(
            flagged(&stack, operator, Term::from(layer.clone()))
                .await?
                .is_empty(),
            "{name} reads as empty"
        );
    }
    Ok(())
}

/// L0 rows `session:<name>` and `channel:<name>`, "Exists when: ... the
/// host opens it from Rust": opening one creates it and its record and
/// schedules a poll, so a subscription on the records reacts; opening it
/// again commits nothing, writes nothing into `session:` and emits no
/// edit. A name of another scheme opened as a session layer or a
/// channel is refused with `InvalidPlacement`, and nothing is created.
async fn open_from_rust_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    let stack = branch.stack().perform(operator).await?;
    let (tab, mail): (Entity, Entity) = ("session:tab".parse()?, "channel:mail".parse()?);
    let mut records = stack.subscription(records_query());
    records.poll(operator).await?;
    stack.settle(operator).await?;
    assert!(!stack.poll_scheduled());

    stack.session(&tab)?;
    assert!(stack.poll_scheduled(), "creating it scheduled a poll");
    stack.channel(&mail)?;
    assert!(stack.layers().contains(&tab) && stack.layers().contains(&mail));
    assert_eq!(records_of(&stack, &tab), vec![session_type()]);
    assert_eq!(records_of(&stack, &mail), vec![channel_type()]);
    assert!(records.poll(operator).await?.is_some());
    assert_eq!(records.results().len(), 2, "{:?}", records.results());
    stack.settle(operator).await?;

    let (head, sequence) = (branch.revision(), own(&stack).revision().sequence);
    stack.session(&tab)?;
    stack.channel(&mail)?;
    assert!(
        !stack.poll_scheduled(),
        "opening it again schedules nothing"
    );
    assert_eq!(own(&stack).revision().sequence, sequence, "writes nothing");
    branch.refresh(operator).await?;
    assert_eq!(branch.revision(), head, "commits nothing");
    assert!(records.poll(operator).await?.is_none(), "emits no edit");

    let layers = stack.layers();
    for name in ["memory:notes", "mail:box", "channel:x"] {
        let refused = stack.session(&name.parse()?).map(|_| ());
        assert!(
            matches!(&refused, Err(CommitError::InvalidPlacement { .. })),
            "{name}: {refused:?}"
        );
    }
    for name in ["memory:notes", "mail:box", "session:x"] {
        let refused = stack.channel(&name.parse()?).map(|_| ());
        assert!(
            matches!(&refused, Err(CommitError::InvalidPlacement { .. })),
            "{name}: {refused:?}"
        );
    }
    assert_eq!(stack.layers(), layers, "nothing was created");
    assert_eq!(own(&stack).revision().sequence, sequence, "nor recorded");
    Ok(())
}

/// L0, the discovery bullet: a write and a Rust open of one session
/// layer racing on two handles of one stack create one layer and one
/// record, and the write lands in it.
async fn write_and_open_race_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    let stack = branch.stack().perform(operator).await?;
    let race: Entity = "session:race".parse()?;
    let doc: Entity = "doc:1".parse()?;
    let (one, two) = (stack.clone(), stack.clone());
    let opened = race.clone();
    let (written, open) = futures_util::join!(
        one.assert(flag(&doc).at(race.clone())).perform(operator),
        async move { two.session(&opened) },
    );
    written?;
    open?;
    assert_eq!(
        stack
            .layers()
            .iter()
            .filter(|layer| **layer == race)
            .count(),
        1
    );
    assert_eq!(records_of(&stack, &race), vec![session_type()]);
    assert_eq!(
        flagged(&stack, operator, Term::from(race.clone())).await?,
        vec![doc.to_string()]
    );
    Ok(())
}

/// L0, the discovery bullet, the record's lifetime: the stack's session
/// store holds layer and record, so a stack opened afresh on the branch
/// holds neither; a backup that keeps a session layer keeps its record,
/// and one that leaves an empty layer out leaves its record out. A
/// channel is not backed up, and neither is its record.
async fn record_lifetime_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    let (kept, empty, mail): (Entity, Entity, Entity) = (
        "session:kept".parse()?,
        "session:empty".parse()?,
        "channel:mail".parse()?,
    );
    let backup = {
        let stack = branch.stack().perform(operator).await?;
        stack
            .assert(flag(&"doc:1".parse()?).at(kept.clone()))
            .perform(operator)
            .await?;
        stack.session(&empty)?;
        stack.channel(&mail)?;
        assert_eq!(listed(&stack, operator).await?.len(), 3);
        stack.backup()
    };

    let fresh = branch.stack().perform(operator).await?;
    for layer in [&kept, &empty, &mail] {
        assert!(fresh.layer(layer).is_none(), "{layer}");
        assert!(records_of(&fresh, layer).is_empty(), "{layer}");
    }
    assert!(listed(&fresh, operator).await?.is_empty());

    let restored = branch.stack().restore(backup).perform(operator).await?;
    assert!(restored.layer(&kept).is_some());
    assert_eq!(records_of(&restored, &kept), vec![session_type()]);
    for layer in [&empty, &mail] {
        assert!(restored.layer(layer).is_none(), "{layer}");
        assert!(records_of(&restored, layer).is_empty(), "{layer}");
    }
    assert_eq!(
        listed(&restored, operator).await?,
        vec![format!("{kept} {:?}", session_type())]
    );
    Ok(())
}

/// L0, "a created layer is the stack's own": another stack on the same
/// branch neither holds this stack's session layers and channels nor
/// sees their records.
async fn another_stack_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    let (mine, theirs) = (
        branch.stack().perform(operator).await?,
        branch.stack().perform(operator).await?,
    );
    let (tab, mail): (Entity, Entity) = ("session:tab".parse()?, "channel:mail".parse()?);
    let doc: Entity = "doc:1".parse()?;
    mine.assert(flag(&doc).at(tab.clone()))
        .assert(flag(&doc).at(mail.clone()))
        .perform(operator)
        .await?;
    assert_eq!(listed(&mine, operator).await?.len(), 2);
    for layer in [&tab, &mail] {
        assert!(theirs.layer(layer).is_none(), "{layer}");
        assert!(records_of(&theirs, layer).is_empty(), "{layer}");
    }
    assert!(listed(&theirs, operator).await?.is_empty());
    assert!(
        flagged(&theirs, operator, Term::from(tab.clone()))
            .await?
            .is_empty()
    );
    Ok(())
}

/// L0 rows `session:<name>` and `channel:<name>`, odd names: the bare
/// scheme, names holding `/`, `:`, a space, a very long name, a non-ASCII
/// one, one that looks like another scheme. Each is either refused where
/// it is written, as no entity (`Entity::from_str`: a name with a space),
/// or works: a write
/// into it lands and reads back, and creates its record, the bare
/// schemes excepted, which every stack holds and does not record. None
/// panics.
async fn odd_names_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    let stack = branch.stack().perform(operator).await?;
    let long = format!("session:{}", "x".repeat(4096));
    let names = [
        "session:",
        "channel:",
        "session:a/b",
        "session:a:b",
        "session:a b",
        long.as_str(),
        "session:日本語",
        "session:memory:x",
        "channel:session:x",
        "session:%2F",
    ];
    let doc: Entity = "doc:1".parse()?;
    let mut works = Vec::new();
    let mut refused = Vec::new();
    for name in names {
        let Ok(layer) = name.parse::<Entity>() else {
            refused.push(name.to_string());
            continue;
        };
        let channel = name.starts_with("channel:");
        stack
            .assert(flag(&doc).at(layer.clone()))
            .perform(operator)
            .await?;
        if !channel {
            assert_eq!(
                flagged(&stack, operator, Term::from(layer.clone())).await?,
                vec![doc.to_string()],
                "{name} reads back its write"
            );
        }
        let bare = name == "session:" || name == "channel:";
        let expected = match (bare, channel) {
            (true, _) => vec![],
            (false, true) => vec![channel_type()],
            (false, false) => vec![session_type()],
        };
        assert_eq!(records_of(&stack, &layer), expected, "{name}");
        works.push(name.to_string());
    }
    // A space is no entity: refused where the name is written. Every
    // other name works.
    assert_eq!(refused, vec!["session:a b".to_string()], "works: {works:?}");
    assert_eq!(works.len(), names.len() - 1);
    Ok(())
}

/// L0, the discovery bullet, a record found in durable data: a session
/// layer's or a channel's `dialog.layer/type` in the primary (as v0.5.0
/// stored a declared session layer, or a peer writes) or in a durable
/// layer's tree creates nothing, never fails the open, a read or a
/// commit, and is reported as set aside; unrelated reads answer as
/// before.
async fn record_in_durable_data_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let raw = |name: &str, kind: &str| -> Result<Instruction> {
        Ok(Instruction::Assert(
            Fact {
                the: layer_type_attr(),
                of: name.parse()?,
                is: Value::Entity(kind.parse()?),
            },
            Cardinality::One,
        ))
    };
    // A tree another writer minted holding a record, which a peer's
    // pointer of `memory:notes` brings.
    let donor = repo.branch("donor").open().perform(operator).await?;
    donor
        .commit(stream::iter(vec![raw("session:held", "session:")?]))
        .perform(operator)
        .await?;
    donor.refresh(operator).await?;
    let minted = donor.revision().expect("the donor's revision");

    let branch = repo.branch("main").open().perform(operator).await?;
    let notes: Entity = "memory:notes".parse()?;
    branch
        .transaction()
        .assert(LayerDeclaration::new(notes.clone(), LayerType::Branch))
        .assert(
            the!("doc/title")
                .of("doc:0".parse::<Entity>()?)
                .is("Kept".to_string()),
        )
        .commit()
        .publish()
        .perform(operator)
        .await?;
    let mut arrived = Changes::new();
    for (name, kind) in [("session:peer", "session:"), ("channel:peer", "channel:")] {
        arrived.associate(
            layer_type_attr(),
            name.parse()?,
            Value::Entity(kind.parse()?),
            Cardinality::One,
        );
    }
    arrived.associate(
        branch_revision_attr(),
        notes.clone(),
        revision_entity(&minted),
        Cardinality::One,
    );
    arrived.associate(
        branch_tree_attr(),
        notes.clone(),
        tree_value(&minted.tree),
        Cardinality::One,
    );
    arrive(&branch, operator, arrived).await?;
    branch.refresh(operator).await?;

    let stack = branch.stack().perform(operator).await?;
    for name in ["session:peer", "channel:peer", "session:held"] {
        let layer: Entity = name.parse()?;
        assert!(stack.layer(&layer).is_none(), "{name}: creates nothing");
        assert!(
            records_of(&stack, &layer).is_empty(),
            "{name}: records nothing"
        );
    }
    let mut aside: Vec<String> = stack
        .set_aside()
        .iter()
        .map(|aside| aside.layer.to_string())
        .collect();
    aside.sort();
    assert_eq!(aside, vec!["channel:peer", "session:held", "session:peer"]);
    let doc: Entity = "doc:1".parse()?;
    stack
        .assert(flag(&doc).at(session_layer()))
        .assert(the!("doc/title").of(doc.clone()).is("T".to_string()))
        .perform(operator)
        .await?;
    assert_eq!(
        committed(&branch, operator, "doc/title", &doc).await?.len(),
        1
    );
    assert_eq!(
        committed(&branch, operator, "doc/title", &"doc:0".parse()?)
            .await?
            .len(),
        1,
        "an unrelated read answers as before"
    );
    Ok(())
}

/// L0, the discovery bullet and the calls table (L-a): a record written
/// by hand. Through a stack, a commit asserting a session layer's or a
/// channel's record into `session:` opens that layer, as a write into it
/// would; one a rule derives into `session:` does too. The record of a
/// durable name in `session:`, of a session name in the primary or in
/// another session layer, one of the wrong type, and the retraction of a
/// record are refused at the commit with `InvalidPlacement`, and nothing
/// is written; a firing that derives a durable name's record into
/// `session:` is set aside and reported.
async fn hand_written_record_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    let stack = branch.stack().perform(operator).await?;
    let record = |name: &str, kind: &str| -> Result<Changes> {
        let mut changes = Changes::new();
        changes.associate(
            layer_type_attr(),
            name.parse()?,
            Value::Entity(kind.parse()?),
            Cardinality::One,
        );
        Ok(changes)
    };

    for (name, kind, expected) in [
        ("session:byhand", "session:", session_type()),
        ("channel:byhand", "channel:", channel_type()),
    ] {
        let layer: Entity = name.parse()?;
        stack
            .assert(record(name, kind)?.into_layer(session_layer()))
            .perform(operator)
            .await?;
        assert!(stack.layers().contains(&layer), "{name} was opened");
        assert_eq!(records_of(&stack, &layer), vec![expected], "{name}");
    }

    let refusals: Vec<(&str, Changes)> = vec![
        (
            "a durable name in session:",
            record("memory:x", "branch:")?.into_layer(session_layer()),
        ),
        (
            "a session record of the wrong type",
            record("session:wrong", "channel:")?.into_layer(session_layer()),
        ),
        (
            "a session record in another session layer",
            record("session:elsewhere", "session:")?.into_layer("session:other".parse()?),
        ),
        (
            "a session record in the primary",
            record("session:durable", "session:")?,
        ),
    ];
    for (what, changes) in refusals {
        let (head, sequence, layers) = (
            branch.revision(),
            own(&stack).revision().sequence,
            stack.layers(),
        );
        let refused = stack.assert(changes).perform(operator).await;
        assert!(
            matches!(&refused, Err(CommitError::InvalidPlacement { .. })),
            "{what}: {refused:?}"
        );
        branch.refresh(operator).await?;
        assert_eq!(branch.revision(), head, "{what}: the primary did not move");
        assert_eq!(
            own(&stack).revision().sequence,
            sequence,
            "{what}: session: neither"
        );
        assert_eq!(stack.layers(), layers, "{what}: no layer was created");
    }

    let byhand: Entity = "session:byhand".parse()?;
    let sequence = own(&stack).revision().sequence;
    let mut retraction = Changes::new();
    retraction.dissociate(layer_type_attr(), byhand.clone(), session_type());
    let refused = stack
        .assert(retraction.into_layer(session_layer()))
        .perform(operator)
        .await;
    assert!(
        matches!(&refused, Err(CommitError::InvalidPlacement { .. })),
        "a record's retraction: {refused:?}"
    );
    assert_eq!(own(&stack).revision().sequence, sequence);
    assert_eq!(records_of(&stack, &byhand), vec![session_type()]);

    // A rule writing into `session:` the record of the layer its body
    // binds from a command: opening a session layer or a channel, and
    // set aside and reported for a durable name.
    let opening: InductiveRule = serde_json::from_value(serde_json::json!({
        "assert!": {
            "with": { "type": { "the": "dialog.layer/type", "as": "Entity", "in": "session:" } }
        },
        "when": [{
            "assert": {
                "with": {
                    "layer": { "the": "cmd.open/layer", "as": "Entity" },
                    "kind": { "the": "cmd.open/kind", "as": "Entity" }
                }
            },
            "where": {
                "this": { "?": { "name": "cmd" } },
                "layer": { "?": { "name": "this" } },
                "kind": { "?": { "name": "type" } }
            }
        }]
    }))?;
    let opener = opening.this();
    install(&branch, operator, opening).await?;
    let open = |command: &str, layer: &str, kind: &str| -> Result<Changes> {
        let (command, layer, kind): (Entity, Entity, Entity) =
            (command.parse()?, layer.parse()?, kind.parse()?);
        let mut changes = Changes::new();
        the!("cmd.open/layer")
            .of(command.clone())
            .is(layer)
            .assert(&mut changes);
        the!("cmd.open/kind")
            .of(command)
            .is(kind)
            .assert(&mut changes);
        Ok(changes)
    };
    for (command, name, kind, expected) in [
        ("cmd:1", "session:ruled", "session:", session_type()),
        ("cmd:2", "channel:ruled", "channel:", channel_type()),
    ] {
        stack
            .assert(open(command, name, kind)?)
            .perform(operator)
            .await?;
        let layer: Entity = name.parse()?;
        assert!(stack.layers().contains(&layer), "{name} was opened");
        assert_eq!(records_of(&stack, &layer), vec![expected], "{name}");
    }
    assert!(set_aside_reasons(&stack, &opener).is_empty());
    let layers = stack.layers();
    stack
        .assert(open("cmd:3", "memory:ruled", "branch:")?)
        .perform(operator)
        .await?;
    assert_eq!(stack.layers(), layers, "a durable record opens nothing");
    assert!(records_of(&stack, &"memory:ruled".parse()?).is_empty());
    assert_eq!(
        set_aside_reasons(&stack, &opener).len(),
        1,
        "the firing was set aside and reported"
    );
    Ok(())
}

/// L0 row `memory:<name>`: a durable layer exists once declared. Before
/// that a read of it is empty; a direct write into it is refused,
/// `UnboundLayer`, and nothing is written; what a rule derives into it
/// is set aside and reported; declaring it on a live stack builds it,
/// and a subscription that read it as empty then reacts.
async fn undeclared_memory_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    install(
        &branch,
        operator,
        ping(serde_json::json!({ "?": { "name": "at" } }))?,
    )
    .await?;
    let rule = ping(serde_json::json!({ "?": { "name": "at" } }))?.this();
    let stack = branch.stack().perform(operator).await?;
    let later: Entity = "memory:later".parse()?;
    let doc: Entity = "doc:1".parse()?;

    let mut bound = stack.subscription(flags_in(Term::from(later.clone())));
    bound.poll(operator).await?;
    assert!(bound.results().is_empty(), "reads as empty");

    let (head, sequence) = (branch.revision(), own(&stack).revision().sequence);
    let refused = stack
        .assert(flag(&doc).at(later.clone()))
        .assert(the!("doc/title").of(doc.clone()).is("T".to_string()))
        .perform(operator)
        .await;
    assert!(
        matches!(&refused, Err(CommitError::UnboundLayer { layer, .. }) if *layer == later.to_string()),
        "{refused:?}"
    );
    branch.refresh(operator).await?;
    assert_eq!(branch.revision(), head, "the primary did not move");
    assert_eq!(own(&stack).revision().sequence, sequence, "nor session:");
    assert!(
        committed(&branch, operator, "doc/title", &doc)
            .await?
            .is_empty()
    );
    assert!(stack.layer(&later).is_none());

    ping_at(&stack, operator, "cmd:1", &later).await?;
    assert_eq!(
        set_aside_reasons(&stack, &rule).len(),
        1,
        "set aside and reported"
    );
    assert!(stack.layer(&later).is_none(), "the firing created nothing");

    branch
        .transaction()
        .assert(LayerDeclaration::new(later.clone(), LayerType::Branch))
        .commit()
        .publish()
        .perform(operator)
        .await?;
    branch.refresh(operator).await?;
    stack
        .assert(flag(&doc).at(later.clone()))
        .perform(operator)
        .await?;
    assert!(stack.layers().contains(&later), "declaring it built it");
    assert!(
        bound.poll(operator).await?.is_some(),
        "the subscription reacts"
    );
    assert_eq!(bound.results().len(), 1, "{:?}", bound.results());
    Ok(())
}

/// L0, "No selection": there is no `active:`. A rule naming it that a
/// peer stored (an earlier release's alias) never fails a commit: what
/// its head writes there lands nowhere, unrelated writes land, and
/// [`Branch::upgrade_rules`] reports it under `unknown_layers` rather
/// than failing. A document naming `:active` is refused at check,
/// `Error::UnknownLayer` (`dialog-notation` `tests/layers.rs`
/// `it_refuses_a_layer_of_no_scheme`); a rule naming it written here is
/// refused at install, `CommitError::UnknownLayer`.
async fn no_active_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    let rule = ping(serde_json::json!("active:"))?;
    let identity = rule.this();
    let refused = branch
        .transaction()
        .assert(rule.clone())
        .commit()
        .publish()
        .perform(operator)
        .await;
    assert!(
        matches!(&refused, Err(CommitError::UnknownLayer { layer, .. }) if layer.to_string() == "active:"),
        "{refused:?}"
    );
    let mut stored = Changes::new();
    rule.assert(&mut stored);
    arrive(&branch, operator, stored).await?;
    branch.refresh(operator).await?;

    let stack = branch.stack().perform(operator).await?;
    let doc: Entity = "doc:t".parse()?;
    ping_at(&stack, operator, "cmd:1", &"memory:".parse()?).await?;
    stack
        .assert(the!("doc/title").of(doc.clone()).is("T".to_string()))
        .perform(operator)
        .await?;
    assert_eq!(
        committed(&branch, operator, "doc/title", &doc).await?.len(),
        1
    );
    assert!(
        committed(&branch, operator, "log/seen", &"cmd:1".parse()?)
            .await?
            .is_empty(),
        "its head lands nowhere"
    );
    let upgraded = branch.upgrade_rules().perform(operator).await?;
    assert!(
        upgraded
            .unknown_layers
            .iter()
            .any(|(rule, layer)| *rule == identity && layer.to_string() == "active:"),
        "{upgraded:?}"
    );
    Ok(())
}

/// Every case, on one provider.
macro_rules! cases {
    ($provider:ident, $root:ident = $make:expr, $session:expr) => {
        mod $provider {
            use super::*;

            #[dialog_common::test]
            async fn it_reads_an_unknown_session_layer_as_empty() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                read_of_unknown_session_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_reads_an_unknown_channel_as_empty() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                read_of_unknown_channel_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_creates_and_records_a_session_layer_on_its_first_write() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                write_creates_session_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_creates_and_records_a_channel_on_its_first_write() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                write_creates_channel_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_creates_and_records_a_layer_a_rule_head_writes_into() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                rule_write_creates_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_records_a_layer_two_writes_create_once() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                two_writes_one_record_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_creates_and_records_a_layer_a_retraction_names() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                retraction_creates_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_creates_and_records_a_layer_opened_from_rust_once() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                open_from_rust_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_records_a_layer_a_write_and_an_open_race_to_create_once() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                write_and_open_race_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_discards_a_layer_and_its_record_together() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                record_lifetime_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_keeps_a_stacks_layers_and_records_from_another_stack() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                another_stack_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_takes_or_refuses_odd_layer_names_without_panicking() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                odd_names_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_sets_aside_a_layer_record_found_in_durable_data() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                record_in_durable_data_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_opens_a_layer_whose_record_is_written_by_hand() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                hand_written_record_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_holds_an_undeclared_memory_layer_to_its_declaration() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                undeclared_memory_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_names_no_active_layer() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                no_active_scenario(&session, &peer).await
            }
        }
    };
}

// The volatile provider needs no root.
cases!(volatile, _root = (), test_session_with_peer().await);

// Native only: the filesystem provider is the native one. In the browser
// a branch is kept in IndexedDB and OPFS, and the web run of the
// `volatile` cases pins the same scenarios there.
#[cfg(not(target_arch = "wasm32"))]
cases!(
    filesystem,
    root = tempfile::tempdir()?,
    filesystem_session_with_peer(root.path()).await?
);
