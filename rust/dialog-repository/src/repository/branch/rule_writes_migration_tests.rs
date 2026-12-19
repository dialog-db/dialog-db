//! Rules a release before writes stored, in body format 4, are moved by
//! `Branch::upgrade_rules` to the format of a set of writes and to the
//! identities it gives them, and then fire and derive as they did.
//!
//! Three bodies were captured as bytes on the branch before this change
//! (`refactor/rule-type-names`, 02bc5b2e, unreleased; v0.5.0 wrote format
//! 3): a deductive rule concluding two attributes of one entity, an
//! inductive rule asserting (the toggle) and an inductive rule retracting
//! (a consumed message). Each is landed under the entity that branch
//! stored it under, with the index facts a current install writes
//! re-keyed there, or with the ones the install before this change wrote
//! (an inductive rule's `dialog.rule/induces` naming its concept): inert,
//! since that entity is not its identity now. The upgrade reinstalls each
//! under its identity, in format 6, and leaves no rule fact under the
//! earlier entity. Run on the volatile and the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Changes, Entity, Fact, Relation as CorpusRelation, Selector, Value};
use dialog_corpus::{Statement as _, selector::Constrained};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::concept::query::ConceptQuery;
use dialog_query::query::Output as _;
use dialog_query::rule::body::{WRITES_FORMAT, format_of};
use dialog_query::rule::{DeductiveRuleDescriptor, InductiveRuleDescriptor};
use dialog_query::{
    AttributeStatement, Cardinality, ConceptDescriptor, DeductiveRule, InductiveRule, Parameters,
    Relation, Rule, Term,
};
use futures_util::TryStreamExt as _;
use serde_json::json;

use crate::Branch;
#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};
use crate::rules::source_attr;
use dialog_query::rule::statement::induces_attr;

/// The deductive rule as the release before stored it: `employee {name,
/// role}` from one concept premise reading `alias` and `title`.
const DEDUCTIVE_BEFORE: &str = "a26472756c65a2647768656e81a2657768657265a3622330a1613fa1646e616d65627e30622331a1613fa1646e616d65627e316474686973a1613fa1646e616d65647468697366617373657274a16477697468a2622330a262617365746578743a637468657819746573742e6d6967726174652e736f757263652f616c696173622331a262617365746578743a637468657819746573742e6d6967726174652e736f757263652f7469746c6566646564756365a16477697468a2627e30a262617365746578743a63746865781a746573742e6d6967726174652e656d706c6f7965652f6e616d65627e31a262617365746578743a63746865781a746573742e6d6967726174652e656d706c6f7965652f726f6c6566666f726d617404";
const DEDUCTIVE_ENTITY_BEFORE: &str = "rule:4NRVchUddVecy2WLPdHgXY87B2b8K8TPgn3BCLQMsJjv";

/// The toggle as the release before stored it: `assert!` the item's
/// `done` negated, on a command read in `control:`.
const TOGGLE_BEFORE: &str = "a26472756c65a2647768656e83a2657768657265a2622330a1613fa1646e616d65627e306474686973a1613fa1646e616d65647468697366617373657274a16477697468a1622330a262617368626f6f6c65616e3a637468657164656d6f2e67726f636572792f646f6e65a2657768657265a2622330a1613fa1646e616d6564746869736474686973a1613fa066617373657274a16477697468a1622330a362617367656e746974793a62696ea167656e746974793a68636f6e74726f6c3a63746865781864656d6f2e67726f636572792e746f67676c652f6974656da2657768657265a2626973a1613fa2646e616d65627e316474797065a16474797065a167626f6f6c65616ea06576616c7565a1613fa2646e616d65627e306474797065a16474797065a167626f6f6c65616ea0666173736572746b626f6f6c65616e2f6e6f746761737365727421a16477697468a1627e31a262617368626f6f6c65616e3a637468657164656d6f2e67726f636572792f646f6e6566666f726d617404";
const TOGGLE_ENTITY_BEFORE: &str = "rule:CCqKfwFxDPYwMvvS77s6niSatVMwjzYUEeGR7QaytvEL";

/// The consumer as the release before stored it: `retract!` a message's
/// body on an acknowledgement naming it.
const CONSUME_BEFORE: &str = "a26472756c65a2647768656e82a2657768657265a1622330a1613fa1646e616d65647468697366617373657274a16477697468a1622330a262617367656e746974793a637468657818746573742e6d6967726174652e61636b2f6d657373616765a2657768657265a2622330a1613fa1646e616d65627e306474686973a1613fa1646e616d65647468697366617373657274a16477697468a1622330a262617365746578743a637468657819746573742e6d6967726174652e6d6573736167652f626f6479687265747261637421a16477697468a1627e30a262617365746578743a637468657819746573742e6d6967726174652e6d6573736167652f626f647966666f726d617404";
const CONSUME_ENTITY_BEFORE: &str = "rule:7H2WuHeejipAG5Hd71y3bzHwzb9pyN8LVnCZ9zKMteXs";

fn unhex(hex: &str) -> Vec<u8> {
    (0..hex.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&hex[at..at + 2], 16).expect("hex"))
        .collect()
}

fn relation(the: &str) -> Relation {
    Relation::from(the.parse::<CorpusRelation>().expect("a relation"))
}

/// The deductive rule the fixture holds, as this release compiles it.
fn deductive() -> Result<DeductiveRule> {
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": {
            "name": { "the": "test.migrate.employee/name", "as": "text:" },
            "role": { "the": "test.migrate.employee/role", "as": "text:" }
        } },
        "when": [{
            "assert": { "with": {
                "alias": { "the": "test.migrate.source/alias", "as": "text:" },
                "title": { "the": "test.migrate.source/title", "as": "text:" }
            } },
            "where": {
                "this": { "?": { "name": "this" } },
                "alias": { "?": { "name": "name" } },
                "title": { "?": { "name": "role" } }
            }
        }]
    }))?;
    Ok(descriptor.compile()?)
}

/// The toggle the fixture holds, as this release compiles it: the
/// upgrade renames the loopback it reads, `control:`, `channel:`.
fn toggle() -> Result<InductiveRule> {
    let descriptor: InductiveRuleDescriptor = serde_json::from_value(json!({
        "assert!": { "with": { "flipped": { "the": "demo.grocery/done", "as": "boolean:" } } },
        "when": [
            {
                "assert": { "with": { "item": {
                    "the": "demo.grocery.toggle/item", "as": "entity:", "in": "channel:"
                } } },
                "where": { "this": { "?": {} }, "item": { "?": { "name": "this" } } }
            },
            {
                "assert": { "with": { "done": { "the": "demo.grocery/done", "as": "boolean:" } } },
                "where": { "this": { "?": { "name": "this" } }, "done": { "?": { "name": "done" } } }
            },
            {
                "assert": "boolean/not",
                "where": { "value": { "?": { "name": "done" } }, "is": { "?": { "name": "flipped" } } }
            }
        ]
    }))?;
    Ok(descriptor.compile()?)
}

/// The consumer the fixture holds, as this release compiles it.
fn consume() -> Result<InductiveRule> {
    let descriptor: InductiveRuleDescriptor = serde_json::from_value(json!({
        "retract!": { "with": { "body": { "the": "test.migrate.message/body", "as": "text:" } } },
        "when": [
            {
                "assert": { "with": { "message": { "the": "test.migrate.ack/message", "as": "entity:" } } },
                "where": { "message": { "?": { "name": "this" } } }
            },
            {
                "assert": { "with": { "body": { "the": "test.migrate.message/body", "as": "text:" } } },
                "where": { "this": { "?": { "name": "this" } }, "body": { "?": { "name": "body" } } }
            }
        ]
    }))?;
    Ok(descriptor.compile()?)
}

/// Every `dialog.rule/*` fact the branch holds of `rule`.
async fn rule_facts<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    rule: &Entity,
) -> Result<Vec<Fact>> {
    let facts: Vec<Fact> = branch
        .claims()
        .select(Selector::new().of(rule.clone()))
        .to_owned()
        .perform(session)
        .await?
        .try_collect()
        .await?;
    Ok(facts
        .into_iter()
        .filter(|fact| fact.the.as_str().starts_with("dialog.rule/"))
        .collect())
}

/// The claims of `the` about `of`.
async fn claims_of<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    the: &str,
    of: &Entity,
) -> Result<Vec<Value>> {
    let selector: Selector<Constrained> = Selector::new().the(the.parse()?).of(of.clone());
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

fn claim(the: &str, of: &Entity, is: Value) -> AttributeStatement {
    AttributeStatement {
        the: relation(the),
        of: of.clone(),
        is,
        cardinality: Some(Cardinality::One),
    }
}

/// What `branch` derives of `person`, the employee: its name and role.
async fn employees<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    person: &Entity,
) -> Result<Vec<(Value, Value)>> {
    let predicate: ConceptDescriptor = serde_json::from_value(json!({ "with": {
        "name": { "the": "test.migrate.employee/name", "as": "text:" },
        "role": { "the": "test.migrate.employee/role", "as": "text:" }
    } }))?;
    let mut terms = Parameters::new();
    for name in ["this", "name", "role"] {
        terms.insert(name.into(), Term::var(name));
    }
    let rows = branch
        .query()
        .select(ConceptQuery { terms, predicate })
        .perform(session)
        .try_vec()
        .await?;
    Ok(rows
        .iter()
        .filter(|row| row.entity() == person)
        .filter_map(|row| {
            Some((
                row.source().value_of("name")?.clone(),
                row.source().value_of("role")?.clone(),
            ))
        })
        .collect())
}

/// What the three rules do on `branch`: the employee it derives, the
/// item a command toggles, and the message body an acknowledgement
/// leaves.
async fn behaviour<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
) -> Result<(Vec<(Value, Value)>, Vec<Value>, Vec<Value>)> {
    let person = Entity::new()?;
    let item = Entity::new()?;
    let message = Entity::new()?;
    branch
        .transaction()
        .assert(claim(
            "test.migrate.source/alias",
            &person,
            Value::String("Ada".into()),
        ))
        .assert(claim(
            "test.migrate.source/title",
            &person,
            Value::String("engineer".into()),
        ))
        .assert(claim("demo.grocery/done", &item, Value::Boolean(false)))
        .assert(claim(
            "test.migrate.message/body",
            &message,
            Value::String("hello".into()),
        ))
        .commit()
        .publish()
        .perform(session)
        .await?;
    branch
        .transaction()
        .dispatch(claim(
            "demo.grocery.toggle/item",
            &Entity::new()?,
            Value::Entity(item.clone()),
        ))
        .dispatch(claim(
            "test.migrate.ack/message",
            &Entity::new()?,
            Value::Entity(message.clone()),
        ))
        .commit()
        .publish()
        .perform(session)
        .await?;
    Ok((
        employees(branch, session, &person).await?,
        claims_of(branch, session, "demo.grocery/done", &item).await?,
        claims_of(branch, session, "test.migrate.message/body", &message).await?,
    ))
}

/// Which index facts a fixture's earlier entity holds beside its earlier
/// body.
#[derive(Clone, Copy, Debug)]
enum Indexes {
    /// What a current install writes, re-keyed to the earlier entity.
    Current,
    /// What the install before this change wrote (`rule::statement` on
    /// the main line at 017212e5): the same `conclusion`, `reads`,
    /// `derives` and `on` facts, but an inductive rule's
    /// `dialog.rule/induces` holding the concept it concluded, where this
    /// release holds one `on:` entity per relation written.
    Earlier,
}

/// The `dialog.rule/*` facts `rule`'s install writes under its identity,
/// as `indexes` spells them, re-keyed to `before` with `bytes` in place
/// of the body.
async fn landed<S: PeerSpace>(
    scratch: &Branch,
    session: &Peer<S, Session>,
    rule: &Rule,
    before: &Entity,
    bytes: &[u8],
    indexes: Indexes,
    changes: &mut Changes,
) -> Result<()> {
    let this = match rule {
        Rule::Deductive(rule) => rule.this(),
        Rule::Inductive(rule) => rule.this(),
    };
    for fact in rule_facts(scratch, session, &this).await? {
        let is = if fact.the == source_attr() {
            Value::Bytes(bytes.to_vec())
        } else if fact.the == induces_attr() && matches!(indexes, Indexes::Earlier) {
            continue;
        } else {
            fact.is
        };
        statement(fact.the, before, is).assert(changes);
    }
    if let (Rule::Inductive(rule), Indexes::Earlier) = (rule, indexes) {
        statement(
            induces_attr(),
            before,
            Value::Entity(rule.conclusion().this()),
        )
        .assert(changes);
    }
    Ok(())
}

/// A rule fact about `of`, under cardinality many, as rule facts are
/// written.
fn statement(the: CorpusRelation, of: &Entity, is: Value) -> AttributeStatement {
    AttributeStatement {
        the: Relation::from(the),
        of: of.clone(),
        is,
        cardinality: Some(Cardinality::Many),
    }
}

async fn upgraded_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    indexes: Indexes,
) -> Result<()> {
    let fixtures: [(Rule, &str, &str); 3] = [
        (
            Rule::from(deductive()?),
            DEDUCTIVE_ENTITY_BEFORE,
            DEDUCTIVE_BEFORE,
        ),
        (Rule::from(toggle()?), TOGGLE_ENTITY_BEFORE, TOGGLE_BEFORE),
        (
            Rule::from(consume()?),
            CONSUME_ENTITY_BEFORE,
            CONSUME_BEFORE,
        ),
    ];
    let identity = |rule: &Rule| match rule {
        Rule::Deductive(rule) => (rule.this(), rule.encode()),
        Rule::Inductive(rule) => (rule.this(), rule.encode()),
    };

    // The index facts `indexes` names, re-keyed to each earlier entity,
    // with the earlier body in place of this release's.
    let scratch = test_repo(session, peer).await;
    let scratch = scratch.branch("main").open().perform(session).await?;
    let mut changes = Changes::new();
    for (rule, before, bytes) in &fixtures {
        let (this, body) = identity(rule);
        let before: Entity = before.parse()?;
        assert_ne!(this, before, "its identity moved");
        assert_ne!(body, unhex(bytes), "and so did its body");
        assert_eq!(
            format_of(&unhex(bytes)),
            Some(4),
            "the earlier body is format 4"
        );
        scratch
            .transaction()
            .assert(rule)
            .commit()
            .publish()
            .perform(session)
            .await?;
        landed(
            &scratch,
            session,
            rule,
            &before,
            &unhex(bytes),
            indexes,
            &mut changes,
        )
        .await?;
    }

    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    arrive(&branch, session, changes).await?;
    branch.refresh(session).await?;
    assert_eq!(
        behaviour(&branch, session).await?,
        (
            Vec::new(),
            vec![Value::Boolean(false)],
            vec![Value::String("hello".into())]
        ),
        "no earlier rule derives or fires before the upgrade"
    );

    let upgraded = branch.upgrade_rules().perform(session).await?;
    let mut reinstalled = upgraded.reinstalled.clone();
    reinstalled.sort();
    let mut expected: Vec<(Entity, Entity)> = fixtures
        .iter()
        .map(|(rule, before, _)| Ok((before.parse()?, identity(rule).0)))
        .collect::<Result<_>>()?;
    expected.sort();
    assert_eq!(reinstalled, expected, "{upgraded:?}");
    assert!(upgraded.rewritten.is_empty(), "{upgraded:?}");
    assert!(upgraded.undecodable.is_empty(), "{upgraded:?}");
    assert!(upgraded.unmapped.is_empty(), "{upgraded:?}");
    let branch = repo.branch("main").load().perform(session).await?;
    for (rule, before, _) in &fixtures {
        let (this, body) = identity(rule);
        let sources: Vec<Value> = rule_facts(&branch, session, &this)
            .await?
            .into_iter()
            .filter(|fact| fact.the == source_attr())
            .map(|fact| fact.is)
            .collect();
        assert_eq!(sources, vec![Value::Bytes(body.clone())]);
        assert_eq!(format_of(&body), Some(WRITES_FORMAT));
        assert_eq!(
            rule_facts(&branch, session, &before.parse()?).await?,
            Vec::<Fact>::new(),
            "no rule fact is left under {before}"
        );
    }
    assert_eq!(
        behaviour(&branch, session).await?,
        (
            vec![(
                Value::String("Ada".into()),
                Value::String("engineer".into())
            )],
            vec![Value::Boolean(true)],
            Vec::new()
        ),
        "each rule derives and fires as it did"
    );

    // No `dialog.rule/induces` names a concept any more: each one the
    // earlier install wrote is withdrawn with its entity.
    let induced: Vec<Fact> = branch
        .claims()
        .select(Selector::new().the(induces_attr()))
        .to_owned()
        .perform(session)
        .await?
        .try_collect()
        .await?;
    for (rule, _, _) in &fixtures {
        if let Rule::Inductive(rule) = rule {
            let concept = Value::Entity(rule.conclusion().this());
            assert!(
                induced.iter().all(|fact| fact.is != concept),
                "{indexes:?}: an induces naming the concept is left: {induced:?}"
            );
        }
    }

    let again = branch.upgrade_rules().perform(session).await?;
    assert!(again.reinstalled.is_empty(), "{again:?}");
    assert!(again.rewritten.is_empty(), "{again:?}");
    Ok(())
}

#[dialog_common::test]
async fn it_upgrades_rules_stored_before_writes_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    upgraded_scenario(&session, &peer, Indexes::Current).await
}

/// The earlier entities hold exactly what the install before this change
/// wrote, an inductive rule's `dialog.rule/induces` naming the concept it
/// concluded: the upgrade withdraws it with the rest.
#[dialog_common::test]
async fn it_upgrades_rules_with_the_indexes_the_earlier_install_wrote_on_a_volatile_branch()
-> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    upgraded_scenario(&session, &peer, Indexes::Earlier).await
}

/// Native only: the filesystem provider is the native one. In the browser
/// a branch is kept in IndexedDB and OPFS, and the web run of
/// `it_upgrades_rules_with_the_indexes_the_earlier_install_wrote_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_upgrades_rules_with_the_indexes_the_earlier_install_wrote_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    upgraded_scenario(&session, &peer, Indexes::Earlier).await
}

/// Native only: the filesystem provider is the native one. In the browser
/// a branch is kept in IndexedDB and OPFS, and the web run of
/// `it_upgrades_rules_stored_before_writes_on_a_volatile_branch` pins the
/// same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_upgrades_rules_stored_before_writes_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    upgraded_scenario(&session, &peer, Indexes::Current).await
}

/// The seven rules `rule::reference` pins as naming no variable layer, as
/// the code before this change stored them: each its entity and its body
/// (format 4), captured at 2667910a (unreleased; v0.5.0 wrote format 3).
/// The blake3 of each body is that module's `CONSTANT_LAYERS_BEFORE`.
const CONSTANT_LAYERS_BEFORE: [(&str, &str); 7] = [
    (
        "rule:2YKQm1KqbAs9EwGoNHtyr1UQ9c5Ga9S6E1WCHR3uV1PR",
        "a26472756c65a2647768656e83a2657768657265a2622330a1613fa1646e616d65627e306474686973a1613fa1646e616d65647468697366617373657274a16477697468a1622330a262617368626f6f6c65616e3a637468657164656d6f2e67726f636572792f646f6e65a2657768657265a2622330a1613fa1646e616d6564746869736474686973a1613fa066617373657274a16477697468a1622330a262617367656e746974793a63746865781864656d6f2e67726f636572792e746f67676c652f6974656da2657768657265a2626973a1613fa2646e616d65627e316474797065a16474797065a167626f6f6c65616ea06576616c7565a1613fa2646e616d65627e306474797065a16474797065a167626f6f6c65616ea0666173736572746b626f6f6c65616e2f6e6f746761737365727421a16477697468a1627e31a262617368626f6f6c65616e3a637468657164656d6f2e67726f636572792f646f6e6566666f726d617404",
    ),
    (
        "rule:CCqKfwFxDPYwMvvS77s6niSatVMwjzYUEeGR7QaytvEL",
        "a26472756c65a2647768656e83a2657768657265a2622330a1613fa1646e616d65627e306474686973a1613fa1646e616d65647468697366617373657274a16477697468a1622330a262617368626f6f6c65616e3a637468657164656d6f2e67726f636572792f646f6e65a2657768657265a2622330a1613fa1646e616d6564746869736474686973a1613fa066617373657274a16477697468a1622330a362617367656e746974793a62696ea167656e746974793a68636f6e74726f6c3a63746865781864656d6f2e67726f636572792e746f67676c652f6974656da2657768657265a2626973a1613fa2646e616d65627e316474797065a16474797065a167626f6f6c65616ea06576616c7565a1613fa2646e616d65627e306474797065a16474797065a167626f6f6c65616ea0666173736572746b626f6f6c65616e2f6e6f746761737365727421a16477697468a1627e31a262617368626f6f6c65616e3a637468657164656d6f2e67726f636572792f646f6e6566666f726d617404",
    ),
    (
        "rule:2jvX4mRKo5dbpP2Kw7FYyAfysfiVAzCEwv9UzECsAqRV",
        "a26472756c65a2647768656e83a2657768657265a2622330a1613fa1646e616d65627e306474686973a1613fa1646e616d65647468697366617373657274a16477697468a1622330a262617368626f6f6c65616e3a637468657164656d6f2e67726f636572792f646f6e65a2657768657265a2622330a1613fa1646e616d6564746869736474686973a1613fa066617373657274a16477697468a1622330a362617367656e746974793a62696ea167656e746974793a676d656d6f72793a63746865781864656d6f2e67726f636572792e746f67676c652f6974656da2657768657265a2626973a1613fa2646e616d65627e316474797065a16474797065a167626f6f6c65616ea06576616c7565a1613fa2646e616d65627e306474797065a16474797065a167626f6f6c65616ea0666173736572746b626f6f6c65616e2f6e6f746761737365727421a16477697468a1627e31a262617368626f6f6c65616e3a637468657164656d6f2e67726f636572792f646f6e6566666f726d617404",
    ),
    (
        "rule:9tGe2vfVyNnpfzWEBzoFypdLKTgUcuCNmuUzhe3F9ST",
        "a26472756c65a2647768656e81a2657768657265a3622330a168696e74656765723a05622331a1613fa1646e616d65627e306474686973a1613fa1646e616d65647468697366617373657274a16477697468a2622330a163746865706f72672f706572736f6e2d6c6576656c622331a262617365746578743a637468656f6f72672f706572736f6e2d6e616d6566646564756365a16477697468a1627e30a362617365746578743a62696ea167656e746974793a676d656d6f72793a63746865716f72672f656d706c6f7965652d6e616d6566666f726d617404",
    ),
    (
        "rule:B5u54NwbwLpyZz9ZoekTApBc411PkGgm7F5Ky5QFFnWJ",
        "a26472756c65a2647768656e81a2657768657265a3622330a168696e74656765723a05622331a1613fa1646e616d65627e306474686973a1613fa1646e616d65647468697366617373657274a16477697468a2622330a163746865706f72672f706572736f6e2d6c6576656c622331a362617365746578743a62696ea167656e746974793a68636f6e74726f6c3a637468656f6f72672f706572736f6e2d6e616d6566646564756365a16477697468a1627e30a262617365746578743a63746865716f72672f656d706c6f7965652d6e616d6566666f726d617404",
    ),
    (
        "rule:Gmg3oEP5aeTEhgy8iRF1CBwm4GAm4x344XJ1oL7zsUUU",
        "a26472756c65a2647768656e81a2657768657265a3622330a168696e74656765723a05622331a1613fa1646e616d65627e306474686973a1613fa1646e616d65647468697366617373657274a16477697468a2622330a163746865706f72672f706572736f6e2d6c6576656c622331a362617365746578743a62696ea167656e746974793a68636f6e74726f6c3a637468656f6f72672f706572736f6e2d6e616d6566646564756365a16477697468a1627e30a362617365746578743a62696ea167656e746974793a676d656d6f72793a63746865716f72672f656d706c6f7965652d6e616d6566666f726d617404",
    ),
    (
        "rule:FPbYYnJbqh72Xc4XajDVf5nHWdbfqAfq68GVHdBc63FP",
        "a26472756c65a3647768656e81a2657768657265a3622330a168696e74656765723a05622331a1613fa1646e616d65627e306474686973a1613fa1646e616d65647468697366617373657274a16477697468a2622330a163746865706f72672f706572736f6e2d6c6576656c622331a262617365746578743a637468656f6f72672f706572736f6e2d6e616d6566646564756365a16477697468a1627e30a262617365746578743a63746865716f72672f656d706c6f7965652d6e616d6566756e6c65737381a2657768657265a16474686973a1613fa1646e616d65647468697366617373657274a16477697468a1622330a362617365746578743a62696ea167656e746974793a68636f6e74726f6c3a63746865686f72672f666c616766666f726d617404",
    ),
];

/// The body the previous release stored for the toggle reading its
/// command in `control:` (format 4).
pub(super) fn control_toggle_before() -> Vec<u8> {
    unhex(CONSTANT_LAYERS_BEFORE[1].1)
}

/// The identities of the same seven rules in format 6, as
/// `rule::reference`'s `CONSTANT_LAYERS` pins them.
const CONSTANT_LAYERS_NOW: [&str; 7] = [
    "rule:BVfbHob6udwR3jSSjAEQr2qXG8NitdXrgfFBmTzqbbo",
    "rule:5bi791hrEnpLNnKBMAFLi8E87bmAbR2fgrMDEaeXs9Pt",
    "rule:GkFVPrmtmrEEnqfTLTwNLgW6WCNREAeBxSWzQ4xZoFav",
    "rule:GcNZJbDZxwDbQiZehaKW9PY2CH2jbwyRFhgpp8T4DKsA",
    "rule:EurHuKg5UBYvxy5pBfzMxg9WDLDLW2dosjgJnT6FSfX4",
    "rule:8Q8dmsAhy1jsqhyviSvKi9nZKF6UpPVT33TKPHu7vUZZ",
    "rule:9tnnm2GvsBKDwtonk6Mn58qQGNAK9CFX85FBhn6THYm4",
];

/// The toggle of `rule::reference`, its command read in `layer`.
fn layered_toggle(layer: Option<&str>) -> Result<InductiveRule> {
    let mut command = json!({ "the": "demo.grocery.toggle/item", "as": "entity:" });
    if let Some(layer) = layer {
        command["in"] = layer.into();
    }
    let descriptor: InductiveRuleDescriptor = serde_json::from_value(json!({
        "assert!": { "with": { "flipped": { "the": "demo.grocery/done", "as": "boolean:" } } },
        "when": [
            {
                "assert": { "with": { "item": command } },
                "where": { "this": { "?": {} }, "item": { "?": { "name": "this" } } }
            },
            {
                "assert": { "with": { "done": { "the": "demo.grocery/done", "as": "boolean:" } } },
                "where": { "this": { "?": { "name": "this" } }, "done": { "?": { "name": "done" } } }
            },
            {
                "assert": "boolean/not",
                "where": { "value": { "?": { "name": "done" } }, "is": { "?": { "name": "flipped" } } }
            }
        ]
    }))?;
    Ok(descriptor.compile()?)
}

/// The employee rule of `rule::reference`, its head, its premise and a
/// negated flag each in the layer given, if any.
fn layered_employee(
    head: Option<&str>,
    premise: Option<&str>,
    flag: Option<&str>,
) -> Result<DeductiveRule> {
    let mut rule = json!({
        "deduce": { "with": { "name": { "the": "org/employee-name", "as": "text:" } } },
        "when": [{
            "assert": { "with": {
                "name": { "the": "org/person-name", "as": "text:", "description": "" },
                "level": { "the": "org/person-level" }
            } },
            "where": {
                "this": { "?": { "name": "this" } },
                "name": { "?": { "name": "name" } },
                "level": { "integer:": 5 }
            }
        }]
    });
    if let Some(layer) = head {
        rule["deduce"]["with"]["name"]["in"] = layer.into();
    }
    if let Some(layer) = premise {
        rule["when"][0]["assert"]["with"]["name"]["in"] = layer.into();
    }
    if let Some(layer) = flag {
        rule["unless"] = json!([{
            "assert": { "with": { "flag": { "the": "org/flag", "as": "text:", "in": layer } } },
            "where": { "this": { "?": { "name": "this" } } }
        }]);
    }
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(rule)?;
    Ok(descriptor.compile()?)
}

/// The seven rules, in the order of the constants above, naming the
/// loopback `loopback`: `control:`, as the earlier release named it, or
/// `channel:`, which `upgrade_rules` renames it to.
fn constant_layer_rules(loopback: &str) -> Result<Vec<Rule>> {
    Ok(vec![
        Rule::from(layered_toggle(None)?),
        Rule::from(layered_toggle(Some(loopback))?),
        Rule::from(layered_toggle(Some("memory:"))?),
        Rule::from(layered_employee(Some("memory:"), None, None)?),
        Rule::from(layered_employee(None, Some(loopback), None)?),
        Rule::from(layered_employee(Some("memory:"), Some(loopback), None)?),
        Rule::from(layered_employee(None, None, Some(loopback))?),
    ])
}

/// Every rule entity `branch` holds a body under.
async fn rule_entities<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
) -> Result<Vec<Entity>> {
    let facts: Vec<Fact> = branch
        .claims()
        .select(Selector::new().the(source_attr()))
        .to_owned()
        .perform(session)
        .await?
        .try_collect()
        .await?;
    let mut entities: Vec<Entity> = facts.into_iter().map(|fact| fact.of).collect();
    entities.sort();
    Ok(entities)
}

/// What `branch` derives for `person` and toggles for `item`: the names
/// the employee rules give, and the item's `done` claims.
async fn layered_behaviour<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    person: &Entity,
    item: &Entity,
) -> Result<(Vec<Value>, Vec<Value>)> {
    branch
        .transaction()
        .assert(claim(
            "org/person-name",
            person,
            Value::String("Ada".into()),
        ))
        .assert(claim("org/person-level", person, Value::SignedInt(5)))
        .assert(claim("demo.grocery/done", item, Value::Boolean(false)))
        .commit()
        .publish()
        .perform(session)
        .await?;
    branch
        .transaction()
        .dispatch(claim(
            "demo.grocery.toggle/item",
            &Entity::new()?,
            Value::Entity(item.clone()),
        ))
        .commit()
        .publish()
        .perform(session)
        .await?;
    let predicate: ConceptDescriptor = serde_json::from_value(json!({ "with": {
        "name": { "the": "org/employee-name", "as": "text:" }
    } }))?;
    let mut terms = Parameters::new();
    for name in ["this", "name"] {
        terms.insert(name.into(), Term::var(name));
    }
    let rows = branch
        .query()
        .select(ConceptQuery { terms, predicate })
        .perform(session)
        .try_vec()
        .await?;
    let mut names: Vec<Value> = rows
        .iter()
        .filter(|row| row.entity() == person)
        .filter_map(|row| row.source().value_of("name").cloned())
        .collect();
    names.sort_by_key(|value| format!("{value:?}"));
    let mut done = claims_of(branch, session, "demo.grocery/done", item).await?;
    done.sort_by_key(|value| format!("{value:?}"));
    Ok((names, done))
}

/// Whether `rule` is a deduction whose head names a layer, which a
/// commit refuses ([`crate::RuleError::Placed`]).
fn is_placed(rule: &Rule) -> bool {
    matches!(rule, Rule::Deductive(rule) if rule
        .concluded()
        .into_iter()
        .any(|field| field.descriptor().layer().is_some()))
}

/// `rule` on `branch`: installed by a commit, or, a deduction into a
/// layer, which a commit refuses, arrived as a peer's would.
async fn put<S: PeerSpace>(branch: &Branch, session: &Peer<S, Session>, rule: &Rule) -> Result<()> {
    if is_placed(rule) {
        let mut changes = Changes::new();
        match rule {
            Rule::Deductive(rule) => rule.assert(&mut changes),
            Rule::Inductive(rule) => rule.assert(&mut changes),
        }
        arrive(branch, session, changes).await?;
        return branch.refresh(session).await.map_err(anyhow::Error::from);
    }
    let transaction = match rule {
        Rule::Deductive(rule) => branch.transaction().assert(rule),
        Rule::Inductive(rule) => branch.transaction().assert(rule),
    };
    transaction.commit().publish().perform(session).await?;
    Ok(())
}

/// The rule entities `branch` reports under `dialog.rule/invalid`.
async fn invalid_rules<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
) -> Result<Vec<Entity>> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("reason".into(), Term::var("reason"));
    let rows = branch
        .query()
        .select(ConceptQuery {
            predicate: serde_json::from_value(json!({ "with": {
                "reason": { "the": "dialog.rule/invalid", "as": "text:" }
            }}))?,
            terms,
        })
        .perform(session)
        .try_vec()
        .await?;
    Ok(rows.iter().map(|row| row.entity().clone()).collect())
}

async fn constant_layers_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let identity = |rule: &Rule| match rule {
        Rule::Deductive(rule) => (rule.this(), rule.encode()),
        Rule::Inductive(rule) => (rule.this(), rule.encode()),
    };
    for (rule, now) in constant_layer_rules("control:")?
        .iter()
        .zip(CONSTANT_LAYERS_NOW)
    {
        assert_eq!(identity(rule).0.to_string(), now, "the format 6 pin");
    }
    // A rule naming `control:` is renamed `channel:` by the upgrade, and
    // the layers a rule names are part of its identity: these are the
    // rules the upgrade installs, and their identities.
    let rules = constant_layer_rules("channel:")?;
    let now: Vec<Entity> = rules.iter().map(|rule| identity(rule).0).collect();

    // What a current install writes, re-keyed to each earlier entity,
    // with the earlier body in place of this release's.
    let scratch = test_repo(session, peer).await;
    let scratch = scratch.branch("main").open().perform(session).await?;
    let mut changes = Changes::new();
    for (rule, (before, bytes)) in rules.iter().zip(CONSTANT_LAYERS_BEFORE) {
        let (this, _) = identity(rule);
        let before: Entity = before.parse()?;
        assert_eq!(
            format_of(&unhex(bytes)),
            Some(4),
            "the earlier body is format 4"
        );
        put(&scratch, session, rule).await?;
        for fact in rule_facts(&scratch, session, &this).await? {
            let is = if fact.the == source_attr() {
                Value::Bytes(unhex(bytes))
            } else {
                fact.is
            };
            AttributeStatement {
                the: Relation::from(fact.the),
                of: before.clone(),
                is,
                cardinality: Some(Cardinality::Many),
            }
            .assert(&mut changes);
        }
    }

    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    arrive(&branch, session, changes).await?;
    branch.refresh(session).await?;

    let upgraded = branch.upgrade_rules().perform(session).await?;
    let mut reinstalled = upgraded.reinstalled.clone();
    reinstalled.sort();
    let mut expected: Vec<(Entity, Entity)> = CONSTANT_LAYERS_BEFORE
        .iter()
        .zip(&now)
        .map(|((before, _), now)| Ok((before.parse()?, now.clone())))
        .collect::<Result<_>>()?;
    expected.sort();
    assert_eq!(reinstalled, expected, "{upgraded:?}");
    assert!(upgraded.rewritten.is_empty(), "{upgraded:?}");
    assert!(upgraded.undecodable.is_empty(), "{upgraded:?}");
    assert!(upgraded.unmapped.is_empty(), "{upgraded:?}");
    // The two deductions into `memory:` are no rule here, a deduced fact
    // being in no layer (the maintainer's decision of 2026-12-14): moved
    // all the same, and set aside.
    let mut placed: Vec<Entity> = rules
        .iter()
        .filter(|rule| is_placed(rule))
        .map(|rule| identity(rule).0)
        .collect();
    placed.sort();
    assert_eq!(placed.len(), 2, "the pins hold two deductions into memory:");
    let mut set_aside = upgraded.set_aside.clone();
    set_aside.sort();
    assert_eq!(set_aside, placed, "{upgraded:?}");

    let branch = repo.branch("main").load().perform(session).await?;
    let mut now = now;
    now.sort();
    assert_eq!(
        rule_entities(&branch, session).await?,
        now,
        "exactly the seven format 6 identities hold a body"
    );
    for (rule, (before, _)) in rules.iter().zip(CONSTANT_LAYERS_BEFORE) {
        let (this, body) = identity(rule);
        let sources: Vec<Value> = rule_facts(&branch, session, &this)
            .await?
            .into_iter()
            .filter(|fact| fact.the == source_attr())
            .map(|fact| fact.is)
            .collect();
        assert_eq!(sources, vec![Value::Bytes(body.clone())]);
        assert_eq!(format_of(&body), Some(WRITES_FORMAT));
        assert_eq!(
            rule_facts(&branch, session, &before.parse()?).await?,
            Vec::<Fact>::new(),
            "no rule fact is left under {before}"
        );
    }

    // The branch reports the two it sets aside, and no other.
    let mut reported: Vec<Entity> = invalid_rules(&branch, session).await?;
    reported.sort();
    assert_eq!(reported, placed, "the set-aside rules are reported");

    // Nothing is derived twice: the upgraded branch derives and toggles
    // exactly what a branch the seven rules arrived on does, the five
    // that are rules installed by its own commit and the two deductions
    // into `memory:` as a peer's arrive, set aside.
    let fresh = test_repo(session, peer).await;
    let fresh = fresh.branch("main").open().perform(session).await?;
    for rule in &rules {
        put(&fresh, session, rule).await?;
    }
    let person = Entity::new()?;
    let item = Entity::new()?;
    let upgraded_behaviour = layered_behaviour(&branch, session, &person, &item).await?;
    assert_eq!(
        upgraded_behaviour,
        layered_behaviour(&fresh, session, &person, &item).await?
    );
    assert!(!upgraded_behaviour.0.is_empty(), "{upgraded_behaviour:?}");

    let again = branch.upgrade_rules().perform(session).await?;
    assert!(again.reinstalled.is_empty(), "{again:?}");
    assert!(again.rewritten.is_empty(), "{again:?}");
    Ok(())
}

/// A replica holding the seven rules `rule::reference` pins, as the
/// previous release stored them (format 4), upgrades to exactly their
/// format 6 identities, leaves nothing under the earlier entities and
/// derives nothing twice.
#[dialog_common::test]
async fn it_upgrades_the_pinned_rules_to_their_format_6_identities_on_a_volatile_branch()
-> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    constant_layers_scenario(&session, &peer).await
}

/// Native only: the filesystem provider is the native one. In the browser
/// a branch is kept in IndexedDB and OPFS, and the web run of
/// `it_upgrades_the_pinned_rules_to_their_format_6_identities_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_upgrades_the_pinned_rules_to_their_format_6_identities_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    constant_layers_scenario(&session, &peer).await
}
