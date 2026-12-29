//! A stored rule names its types, so a rule that types a variable has
//! another body, and another identity, than the release before gave it.
//!
//! The toggle's `boolean/not` premise types both its variables boolean.
//! The release before wrote that type as the lattice's bit mask,
//! `{"primitive": {"bits": 2}}`, and stored the toggle under the entity
//! computed from that spelling. Here a branch holds the toggle as that
//! release stored it: inert, since its entity is not its identity now,
//! until `Branch::upgrade_rules` reinstalls it under its identity, after
//! which it fires. Run on the volatile and the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Changes, Entity, Fact, Relation as CorpusRelation, Statement as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::concept::query::ConceptQuery;
use dialog_query::migration::Unmapped;
use dialog_query::query::Output as _;
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::{
    AttributeStatement, Cardinality, DeductiveRule, InductiveRule, Parameters, Relation, Term,
};

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};
use crate::rules::source_attr;
use crate::{Repository, RulesUpgraded};

use super::rule_layer_tests::{install, rule_facts, sources, toggle, toggled};

/// The toggle reading its command in `control:`, as the release before
/// this one stored it (format 4), measured on that release: both
/// variables of its `boolean/not` premise typed
/// `{"primitive": {"bits": 2}}`.
const TOGGLE_BEFORE: &str = "a26472756c65a2647768656e83a2657768657265a2622330a1613fa1646e616d65627e316474686973a1613fa1646e616d65647468697366617373657274a16477697468a1622330a262617368626f6f6c65616e3a637468657164656d6f2e67726f636572792f646f6e65a2657768657265a2622330a1613fa1646e616d6564746869736474686973a1613fa066617373657274a16477697468a1622330a362617367656e746974793a62696ea167656e746974793a68636f6e74726f6c3a63746865781864656d6f2e67726f636572792e746f67676c652f6974656da2657768657265a2626973a1613fa2646e616d65627e306474797065a1697072696d6974697665a16462697473026576616c7565a1613fa2646e616d65627e316474797065a1697072696d6974697665a1646269747302666173736572746b626f6f6c65616e2f6e6f746761737365727421a16477697468a1627e30a262617368626f6f6c65616e3a637468657164656d6f2e67726f636572792f646f6e6566666f726d617404";

/// The entity the release before this one stored that toggle under.
const TOGGLE_ENTITY_BEFORE: &str = "rule:2JEV1wr6DALNGbSk7pgbTUAcPQhQgZf3ZrmTSn5m9sFL";

fn unhex(hex: &str) -> Vec<u8> {
    (0..hex.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&hex[at..at + 2], 16).expect("hex"))
        .collect()
}

/// The toggle as the release before stored it lands on a branch, inert;
/// `upgrade_rules` reinstalls it under the identity its named types give
/// it, the loopback it reads renamed `channel:`, with the body this release writes, withdraws every rule fact from
/// the entity it was under, and a command flips the item. A second
/// upgrade finds nothing.
///
/// With `squatted`, a peer also stored `dialog.rule/x` under the earlier
/// entity, which v0.5.0 let an application write and which the gate now
/// refuses an application, a retraction included: the upgrade withdraws
/// it as machinery and succeeds, and nothing under `dialog.rule/` is left
/// there.
async fn upgraded_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    squatted: bool,
) -> Result<()> {
    let rule: InductiveRule = toggle(Some("channel:"))?;
    let before: Entity = TOGGLE_ENTITY_BEFORE.parse()?;
    let bytes_before = unhex(TOGGLE_BEFORE);
    assert_ne!(rule.this(), before, "the toggle's identity moved");
    assert_ne!(rule.encode(), bytes_before, "and so did its body");

    // What a current install writes, re-keyed to the earlier entity, with
    // the earlier body in place of this release's.
    let scratch = test_repo(session, peer).await;
    let scratch = scratch.branch("main").open().perform(session).await?;
    install(&scratch, session, &[&rule]).await?;
    let mut changes = Changes::new();
    let facts = rule_facts(&scratch, session, &rule.this()).await?;
    assert!(
        facts.iter().any(|fact| fact.the == source_attr()),
        "installed with its body"
    );
    for fact in facts {
        let is = if fact.the == source_attr() {
            Value::Bytes(bytes_before.clone())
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
    if squatted {
        AttributeStatement {
            the: Relation::from("dialog.rule/x".parse::<CorpusRelation>()?),
            of: before.clone(),
            is: Value::String("from a peer".into()),
            cardinality: Some(Cardinality::Many),
        }
        .assert(&mut changes);
    }

    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    arrive(&branch, session, changes).await?;
    branch.refresh(session).await?;
    assert_eq!(
        sources(&repo, session, &before).await?,
        vec![Value::Bytes(bytes_before.clone())],
        "the earlier body under the earlier entity"
    );
    assert_eq!(
        toggled(&branch, session).await?,
        [vec![Value::Boolean(false)], vec![Value::Boolean(false)]],
        "no command flips the item before the upgrade"
    );

    let upgraded = branch.upgrade_rules().perform(session).await?;
    assert_eq!(
        upgraded.reinstalled,
        vec![(before.clone(), rule.this())],
        "{upgraded:?}"
    );
    assert!(upgraded.rewritten.is_empty(), "{upgraded:?}");
    assert!(upgraded.undecodable.is_empty(), "{upgraded:?}");
    assert!(upgraded.unmapped.is_empty(), "{upgraded:?}");
    assert_eq!(
        sources(&repo, session, &rule.this()).await?,
        vec![rule.stored()],
        "under its identity, with the body this release writes"
    );
    assert_eq!(
        rule_facts(&branch, session, &before).await?,
        Vec::<Fact>::new(),
        "no rule fact is left under the earlier entity"
    );
    assert_eq!(
        toggled(&branch, session).await?,
        [vec![Value::Boolean(true)], vec![Value::Boolean(false)]],
        "each command flips the item"
    );

    let branch = repo.branch("main").load().perform(session).await?;
    let again = branch.upgrade_rules().perform(session).await?;
    assert!(again.reinstalled.is_empty(), "{again:?}");
    assert!(again.rewritten.is_empty(), "{again:?}");
    Ok(())
}

/// A rule demanding its value be a natural, of at least 2^70 when
/// `bounded`, as the release before spelled its type: the lattice's
/// derived form, which holds the bound by its order-preserving encoding,
/// so it held a bound past 64 bits.
const WIDE_BOUND_BEFORE: &str = "a26472756c65a2647768656e82a2657768657265a2622330a1613fa1646e616d65627e306474686973a1613fa1646e616d65647468697366617373657274a16477697468a1622330a1637468656c64656d6f2e742f76616c7565a2657768657265a2626973a167726566696e656482a1646269747304a168696e74657276616ca2656c6f776572a267656e636f64656490000000000000001840000000000000000069696e636c7573697665f56a76616c75655f74797065686e61747572616c3a626f66a1613fa1646e616d65627e3066617373657274647479706566646564756365a16477697468a1627e30a1637468656b64656d6f2e742f6b65707466666f726d617404";

/// The rule [`WIDE_BOUND_BEFORE`] holds, its type spelled `is`.
fn demanding(is: serde_json::Value) -> Result<DeductiveRule> {
    let rule: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
        "deduce": { "with": { "value": { "the": "demo.t/kept" } } },
        "when": [
            {
                "assert": { "with": { "value": { "the": "demo.t/value" } } },
                "where": {
                    "this": { "?": { "name": "this" } },
                    "value": { "?": { "name": "value" } }
                }
            },
            { "assert": "type", "where": { "of": { "?": { "name": "value" } }, "is": is } }
        ]
    }))?;
    Ok(rule.compile()?)
}

/// A body the release before stored, whose type is bounded past 64 bits,
/// lands under an entity that is not its identity; `upgrade_rules`
/// reinstalls it under the identity of the bounded rule, not the
/// unbounded one, with the body this release writes for the bounded
/// rule, so the bound survives the upgrade.
async fn wide_bound_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let bounded = demanding(serde_json::json!({
        "type": { "uint": {} }, ">=": { "natural:": "1180591620717411303424" }
    }))?;
    let unbounded = demanding(serde_json::json!({ "type": { "uint": {} } }))?;
    assert_ne!(bounded.this(), unbounded.this(), "the bound is the rule's");

    let earlier = Entity::new()?;
    let mut changes = Changes::new();
    AttributeStatement {
        the: Relation::from(source_attr()),
        of: earlier.clone(),
        is: Value::Bytes(unhex(WIDE_BOUND_BEFORE)),
        cardinality: Some(Cardinality::Many),
    }
    .assert(&mut changes);
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    arrive(&branch, session, changes).await?;
    branch.refresh(session).await?;

    let upgraded = branch.upgrade_rules().perform(session).await?;
    assert_eq!(
        upgraded.reinstalled,
        vec![(earlier.clone(), bounded.this())],
        "{upgraded:?}"
    );
    assert_eq!(
        sources(&repo, session, &bounded.this()).await?,
        vec![bounded.stored()],
        "under the bounded rule's identity, with its body"
    );
    assert_eq!(
        sources(&repo, session, &unbounded.this()).await?,
        Vec::<Value>::new(),
        "nothing under the unbounded rule's"
    );
    let stored = DeductiveRule::decode(&bounded.encode()).map_err(anyhow::Error::msg)?;
    assert_eq!(
        stored.this(),
        bounded.this(),
        "the stored body reads back bounded"
    );
    let branch = repo.branch("main").load().perform(session).await?;
    let again = branch.upgrade_rules().perform(session).await?;
    assert_eq!(
        again,
        RulesUpgraded::default(),
        "a second upgrade finds nothing"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_keeps_a_bound_past_64_bits_through_upgrade_rules_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    wide_bound_scenario(&session, &peer).await
}

/// Native only, as below; the web run of
/// `it_keeps_a_bound_past_64_bits_through_upgrade_rules_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_keeps_a_bound_past_64_bits_through_upgrade_rules_on_a_filesystem_branch() -> Result<()>
{
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    wide_bound_scenario(&session, &peer).await
}

#[dialog_common::test]
async fn it_reinstalls_a_rule_stored_with_type_bits_under_its_named_identity_on_a_volatile_branch()
-> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    upgraded_scenario(&session, &peer, false).await
}

/// Native only: the filesystem provider is the native one. In the browser
/// a branch is kept in IndexedDB and OPFS, and the web run of
/// `it_reinstalls_a_rule_stored_with_type_bits_under_its_named_identity_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reinstalls_a_rule_stored_with_type_bits_under_its_named_identity_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    upgraded_scenario(&session, &peer, false).await
}

#[dialog_common::test]
async fn it_upgrades_a_rule_beside_a_peers_dialog_rule_x_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    upgraded_scenario(&session, &peer, true).await
}

/// Native only, as above; the web run of
/// `it_upgrades_a_rule_beside_a_peers_dialog_rule_x_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_upgrades_a_rule_beside_a_peers_dialog_rule_x_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    upgraded_scenario(&session, &peer, true).await
}

/// A rule that types a variable lands as the release before stored it:
/// its body with the bit masks, under the entity computed from them, with
/// its indexes. On this release, before `upgrade_rules` runs, the rule is
/// retracted: the earlier body is found through the index of what the
/// rule concludes and withdrawn with every index, so the upgrade finds
/// nothing to install again and the rule stays retracted. Run for the
/// toggle, which induces, and for the rule bounded past 64 bits, which
/// deduces.
async fn retracted_before_the_upgrade_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    inductive: bool,
) -> Result<()> {
    let toggle = toggle(Some("channel:"))?;
    let bounded = demanding(serde_json::json!({
        "type": { "uint": {} }, ">=": { "natural:": "1180591620717411303424" }
    }))?;
    let (before, bytes_before, this): (Entity, Vec<u8>, Entity) = if inductive {
        (
            TOGGLE_ENTITY_BEFORE.parse()?,
            unhex(TOGGLE_BEFORE),
            toggle.this(),
        )
    } else {
        (Entity::new()?, unhex(WIDE_BOUND_BEFORE), bounded.this())
    };
    assert_ne!(this, before, "the rule's identity moved");

    let scratch = test_repo(session, peer).await;
    let scratch = scratch.branch("main").open().perform(session).await?;
    let transaction = scratch.transaction();
    let transaction = if inductive {
        transaction.assert(&toggle)
    } else {
        transaction.assert(&bounded)
    };
    transaction.commit().publish().perform(session).await?;
    let mut changes = Changes::new();
    for fact in rule_facts(&scratch, session, &this).await? {
        let is = if fact.the == source_attr() {
            Value::Bytes(bytes_before.clone())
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
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    arrive(&branch, session, changes).await?;
    branch.refresh(session).await?;

    // The author retracts the toggle as they wrote it, reading the
    // loopback the earlier release named `control:`.
    let written = super::rule_layer_tests::toggle(Some("control:"))?;
    let transaction = branch.transaction();
    let transaction = if inductive {
        transaction.retract(&written)
    } else {
        transaction.retract(&bounded)
    };
    transaction.commit().publish().perform(session).await?;
    let branch = repo.branch("main").load().perform(session).await?;
    assert_eq!(
        rule_facts(&branch, session, &before).await?,
        Vec::<Fact>::new(),
        "the retraction withdraws the earlier body and its indexes"
    );

    let upgraded = branch.upgrade_rules().perform(session).await?;
    assert_eq!(
        upgraded,
        RulesUpgraded::default(),
        "the upgrade finds nothing"
    );
    let branch = repo.branch("main").load().perform(session).await?;
    assert_eq!(
        rule_facts(&branch, session, &this).await?,
        Vec::<Fact>::new(),
        "nothing is installed under the rule's identity"
    );
    if inductive {
        assert_eq!(
            toggled(&branch, session).await?,
            [vec![Value::Boolean(false)], vec![Value::Boolean(false)]],
            "and no command flips the item"
        );
    } else {
        assert!(
            kept(&repo, session, &bounded).await?.is_empty(),
            "and the rule derives nothing"
        );
    }
    Ok(())
}

#[dialog_common::test]
async fn it_withdraws_a_typed_rule_retracted_before_the_upgrade_on_a_volatile_branch() -> Result<()>
{
    for inductive in [true, false] {
        let (session, peer) = test_session_with_peer().await;
        retracted_before_the_upgrade_scenario(&session, &peer, inductive).await?;
    }
    Ok(())
}

/// Native only, as above; the web run of
/// `it_withdraws_a_typed_rule_retracted_before_the_upgrade_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_withdraws_a_typed_rule_retracted_before_the_upgrade_on_a_filesystem_branch()
-> Result<()> {
    for inductive in [true, false] {
        let root = tempfile::tempdir()?;
        let (session, peer) = filesystem_session_with_peer(root.path()).await?;
        retracted_before_the_upgrade_scenario(&session, &peer, inductive).await?;
    }
    Ok(())
}

/// What `value` the rule's conclusion holds for each thing, from the
/// branch loaded afresh.
pub(super) async fn kept<S: PeerSpace>(
    repo: &Repository<dialog_credentials::Credential>,
    session: &Peer<S, Session>,
    rule: &DeductiveRule,
) -> Result<Vec<(Entity, Value)>> {
    let branch = repo.branch("main").load().perform(session).await?;
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("value".into(), Term::var("value"));
    let rows = branch
        .query()
        .select(ConceptQuery {
            predicate: rule.conclusion().clone(),
            terms,
        })
        .perform(session)
        .try_vec()
        .await?;
    Ok(rows
        .iter()
        .filter_map(|row| {
            Some((
                row.entity().clone(),
                row.source().value_of("value")?.clone(),
            ))
        })
        .collect())
}

/// Each numeric member, the whole bound its rule is written with, and a
/// value above it. The integer's bound is below zero, under which an
/// integer is derived as the integer it is stored as; above one that is not
/// negative it is derived as a natural
/// (`it_reads_an_integer_type_whose_lower_bound_is_not_negative`).
const BOUND_SPELLINGS: [(&str, i64, Value); 3] = [
    ("int", -5, Value::SignedInt(-3)),
    ("float", 5, Value::Float(7.5)),
    ("uint", 5, Value::UnsignedInt(7)),
];

/// A bound written as a whole number and as the float of that number is
/// one bound: the two spellings are one rule, with one identity and one
/// body, so installing both stores one body, which fires, and
/// `upgrade_rules` finds nothing to do.
async fn bound_spelling_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    for (member, bound, value) in BOUND_SPELLINGS {
        let whole = demanding(serde_json::json!({ "type": { member: {} }, ">=": bound }))?;
        let float = demanding(serde_json::json!({ "type": { member: {} }, ">=": bound as f64 }))?;
        assert_eq!(whole.this(), float.this(), "{member}: one identity");
        assert_eq!(whole.encode(), float.encode(), "{member}: one body");

        let repo = test_repo(session, peer).await;
        let branch = repo.branch("main").open().perform(session).await?;
        let this = Entity::new()?;
        branch
            .transaction()
            .assert(&whole)
            .assert(AttributeStatement {
                the: Relation::from("demo.t/value".parse::<CorpusRelation>()?),
                of: this.clone(),
                is: value.clone(),
                cardinality: Some(Cardinality::Many),
            })
            .commit()
            .publish()
            .perform(session)
            .await?;
        branch
            .transaction()
            .assert(&float)
            .commit()
            .publish()
            .perform(session)
            .await?;
        assert_eq!(
            sources(&repo, session, &whole.this()).await?,
            vec![whole.stored()],
            "{member}: one body under the rule's identity"
        );
        assert_eq!(
            kept(&repo, session, &whole).await?,
            vec![(this, value)],
            "{member}: the rule fires, once"
        );
        let branch = repo.branch("main").load().perform(session).await?;
        let upgraded = branch.upgrade_rules().perform(session).await?;
        assert_eq!(
            upgraded,
            RulesUpgraded::default(),
            "{member}: nothing to upgrade"
        );
    }
    Ok(())
}

#[dialog_common::test]
async fn it_stores_a_bound_written_whole_or_as_a_float_as_one_body_on_a_volatile_branch()
-> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    bound_spelling_scenario(&session, &peer).await
}

/// Native only, as above; the web run of
/// `it_stores_a_bound_written_whole_or_as_a_float_as_one_body_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_stores_a_bound_written_whole_or_as_a_float_as_one_body_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    bound_spelling_scenario(&session, &peer).await
}

/// A rule keeping each value of a thing whose `demo.t/other` is
/// `other`, a constant in a premise.
fn keeping_where_other_is(other: serde_json::Value) -> Result<DeductiveRule> {
    let rule: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
        "deduce": { "with": { "value": { "the": "demo.t/kept" } } },
        "when": [
            {
                "assert": { "with": { "value": { "the": "demo.t/value" } } },
                "where": {
                    "this": { "?": { "name": "this" } },
                    "value": { "?": { "name": "value" } }
                }
            },
            {
                "assert": { "with": { "other": { "the": "demo.t/other" } } },
                "where": { "this": { "?": { "name": "this" } }, "other": other }
            }
        ]
    }))?;
    Ok(rule.compile()?)
}

/// A constant in a premise written as a whole number and as its float
/// (#1006) is one rule with two bodies, so installing both stores two
/// bodies under one entity. Retracting either withdraws both, with every
/// index, so the rule derives nothing and `upgrade_rules` finds nothing
/// to reinstall.
async fn two_constant_spellings_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let whole = keeping_where_other_is(serde_json::json!(5))?;
    let float = keeping_where_other_is(serde_json::json!(5.0))?;
    assert_eq!(whole.this(), float.this(), "one identity");
    assert_ne!(whole.encode(), float.encode(), "two bodies");

    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let this = Entity::new()?;
    branch
        .transaction()
        .assert(&whole)
        .assert(AttributeStatement {
            the: Relation::from("demo.t/value".parse::<CorpusRelation>()?),
            of: this.clone(),
            is: Value::UnsignedInt(7),
            cardinality: Some(Cardinality::Many),
        })
        .assert(AttributeStatement {
            the: Relation::from("demo.t/other".parse::<CorpusRelation>()?),
            of: this.clone(),
            is: Value::UnsignedInt(5),
            cardinality: Some(Cardinality::Many),
        })
        .commit()
        .publish()
        .perform(session)
        .await?;
    branch
        .transaction()
        .assert(&float)
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert_eq!(
        sources(&repo, session, &whole.this()).await?.len(),
        2,
        "two bodies under one entity"
    );
    assert_eq!(
        kept(&repo, session, &whole).await?,
        vec![(this.clone(), Value::UnsignedInt(7))],
        "the rule fires"
    );

    let branch = repo.branch("main").load().perform(session).await?;
    branch
        .transaction()
        .retract(&float)
        .commit()
        .publish()
        .perform(session)
        .await?;
    let branch = repo.branch("main").load().perform(session).await?;
    assert_eq!(
        rule_facts(&branch, session, &whole.this()).await?,
        Vec::<Fact>::new(),
        "both bodies and every index withdrawn"
    );
    assert_eq!(
        kept(&repo, session, &whole).await?,
        Vec::new(),
        "the rule derives nothing"
    );
    let upgraded = branch.upgrade_rules().perform(session).await?;
    assert_eq!(upgraded, RulesUpgraded::default(), "nothing to upgrade");
    Ok(())
}

#[dialog_common::test]
async fn it_withdraws_both_bodies_of_a_constant_written_whole_and_as_a_float_on_a_volatile_branch()
-> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    two_constant_spellings_scenario(&session, &peer).await
}

/// Native only, as above; the web run of
/// `it_withdraws_both_bodies_of_a_constant_written_whole_and_as_a_float_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_withdraws_both_bodies_of_a_constant_written_whole_and_as_a_float_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    two_constant_spellings_scenario(&session, &peer).await
}

/// `body` with every `>=` bound written as the other kind of number: a
/// whole float as the integer, an integer as the float. A build of this
/// branch before bounds had one spelling stored one of the two for one
/// rule, so this is the other body one rule could be stored with.
fn respelled_bound(body: &[u8]) -> Result<Vec<u8>> {
    fn respell(json: &mut serde_json::Value) {
        match json {
            serde_json::Value::Object(entries) => {
                for (key, value) in entries.iter_mut() {
                    if key == ">=" {
                        if let Some(integer) = value.as_i64() {
                            *value = serde_json::json!(integer as f64);
                        } else if let Some(float) = value.as_f64() {
                            *value = match float < 0.0 {
                                true => serde_json::json!(float as i64),
                                false => serde_json::json!(float as u64),
                            };
                        }
                    } else {
                        respell(value);
                    }
                }
            }
            serde_json::Value::Array(items) => items.iter_mut().for_each(respell),
            _ => {}
        }
    }
    let mut json: serde_json::Value = serde_ipld_dagcbor::from_slice(body)?;
    assert_eq!(
        serde_ipld_dagcbor::to_vec(&json)?,
        body,
        "a body reads and writes back as its bytes"
    );
    respell(&mut json);
    Ok(serde_ipld_dagcbor::to_vec(&json)?)
}

/// A branch holding one rule under one identity with both spellings of
/// its bound, as a build that wrote `>= 5` and `>= 5.0` apart stored it
/// when both were installed: two bodies under one entity.
/// `upgrade_rules` rewrites the body in the other spelling into the one
/// this build writes, after which the entity holds one body, the rule
/// fires once, and a second upgrade finds nothing.
async fn two_bound_spellings_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    for (member, bound, value) in BOUND_SPELLINGS.into_iter().take(2) {
        let rule = demanding(serde_json::json!({ "type": { member: {} }, ">=": bound }))?;
        let other = respelled_bound(&rule.encode())?;
        assert_ne!(other, rule.encode(), "{member}: the other spelling");
        assert_eq!(
            DeductiveRule::decode(&other)
                .map_err(anyhow::Error::msg)?
                .this(),
            rule.this(),
            "{member}: of one rule"
        );

        let repo = test_repo(session, peer).await;
        let branch = repo.branch("main").open().perform(session).await?;
        let this = Entity::new()?;
        branch
            .transaction()
            .assert(&rule)
            .assert(AttributeStatement {
                the: Relation::from("demo.t/value".parse::<CorpusRelation>()?),
                of: this.clone(),
                is: value.clone(),
                cardinality: Some(Cardinality::Many),
            })
            .commit()
            .publish()
            .perform(session)
            .await?;
        let mut changes = Changes::new();
        AttributeStatement {
            the: Relation::from(source_attr()),
            of: rule.this(),
            is: Value::Bytes(other.clone()),
            cardinality: Some(Cardinality::Many),
        }
        .assert(&mut changes);
        arrive(&branch, session, changes).await?;
        branch.refresh(session).await?;
        let mut stored = sources(&repo, session, &rule.this()).await?;
        stored.sort_by_key(|value| format!("{value:?}"));
        let mut both = vec![rule.stored(), Value::Bytes(other)];
        both.sort_by_key(|value| format!("{value:?}"));
        assert_eq!(stored, both, "{member}: two bodies under one entity");

        let branch = repo.branch("main").load().perform(session).await?;
        let upgraded = branch.upgrade_rules().perform(session).await?;
        assert_eq!(
            upgraded.rewritten,
            vec![rule.this()],
            "{member}: {upgraded:?}"
        );
        assert!(upgraded.reinstalled.is_empty(), "{member}: {upgraded:?}");
        assert!(upgraded.undecodable.is_empty(), "{member}: {upgraded:?}");
        assert_eq!(
            sources(&repo, session, &rule.this()).await?,
            vec![rule.stored()],
            "{member}: one body after the upgrade"
        );
        assert_eq!(
            kept(&repo, session, &rule).await?,
            vec![(this, value)],
            "{member}: the rule fires, once"
        );
        let branch = repo.branch("main").load().perform(session).await?;
        let again = branch.upgrade_rules().perform(session).await?;
        assert_eq!(again, RulesUpgraded::default(), "{member}: nothing again");
    }
    Ok(())
}

#[dialog_common::test]
async fn it_rewrites_a_bound_stored_in_the_other_spelling_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    two_bound_spellings_scenario(&session, &peer).await
}

/// Native only, as above; the web run of
/// `it_rewrites_a_bound_stored_in_the_other_spelling_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_rewrites_a_bound_stored_in_the_other_spelling_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    two_bound_spellings_scenario(&session, &peer).await
}

/// [`WIDE_BOUND_BEFORE`] with its type's interval replaced: the members
/// `bits` and one bound, `value` under `slot` (`lower` or `upper`),
/// inclusive, written as the release before wrote an interval, by the
/// order-preserving encoding of its value.
fn bounded_before(bits: u16, slot: &str, value: &Value) -> Result<Vec<u8>> {
    let mut body: serde_json::Value = serde_ipld_dagcbor::from_slice(&unhex(WIDE_BOUND_BEFORE))?;
    let refined = body["rule"]["when"]
        .as_array_mut()
        .and_then(|premises| {
            premises
                .iter_mut()
                .find(|premise| premise["assert"] == "type")
        })
        .map(|premise| &mut premise["where"]["is"]["refined"])
        .ok_or_else(|| anyhow::anyhow!("the type premise"))?;
    let encoded: Vec<serde_json::Value> = dialog_corpus::encode_value_owned(value)
        .into_iter()
        .map(serde_json::Value::from)
        .collect();
    *refined = serde_json::json!([
        { "bits": bits },
        { "interval": {
            slot: { "encoded": encoded, "inclusive": true },
            "value_type": value.data_type().uri(),
        } }
    ]);
    Ok(serde_ipld_dagcbor::to_vec(&body)?)
}

/// A body the release before stored whose type this release refuses (a
/// float at least `inf`, which admits that infinity alone and which no
/// body spells, or naturals at most -1) lands on a branch;
/// `upgrade_rules` lists its entity under `undecodable`, leaves the body
/// where it is and installs nothing, and a second upgrade lists it again
/// and writes nothing. The rule is answered under `dialog.rule/error` as
/// `ill-typed`, and under `dialog.rule/invalid` with the same reason.
async fn refused_bound_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    for (bits, slot, value) in [
        (1u16 << 4, "lower", Value::Float(f64::INFINITY)),
        (1u16 << 2, "upper", Value::SignedInt(-1)),
    ] {
        let bytes = bounded_before(bits, slot, &value)?;
        let earlier = Entity::new()?;
        let mut changes = Changes::new();
        AttributeStatement {
            the: Relation::from(source_attr()),
            of: earlier.clone(),
            is: Value::Bytes(bytes.clone()),
            cardinality: Some(Cardinality::Many),
        }
        .assert(&mut changes);
        let repo = test_repo(session, peer).await;
        let branch = repo.branch("main").open().perform(session).await?;
        arrive(&branch, session, changes).await?;
        branch.refresh(session).await?;
        let before = branch.revision();
        assert!(before.is_some(), "{value:?}: the body was committed");

        let upgraded = branch.upgrade_rules().perform(session).await?;
        assert_eq!(
            upgraded,
            RulesUpgraded {
                undecodable: vec![earlier.clone()],
                ..RulesUpgraded::default()
            },
            "{value:?}: listed undecodable, nothing written"
        );
        assert_eq!(
            sources(&repo, session, &earlier).await?,
            vec![Value::Bytes(bytes)],
            "{value:?}: the body left where it is"
        );
        let branch = repo.branch("main").load().perform(session).await?;
        assert_eq!(
            branch.revision(),
            before,
            "{value:?}: the branch stands where it stood"
        );
        let again = branch.upgrade_rules().perform(session).await?;
        assert_eq!(again, upgraded, "{value:?}: the same again");
        let branch = repo.branch("main").load().perform(session).await?;
        assert_eq!(
            branch.revision(),
            before,
            "{value:?}: the branch stands where it stood after the second upgrade"
        );

        // Where an embedder learns why the rule is inert.
        let errors = diagnosed(&branch, session, "dialog.rule/error").await?;
        let [(rule, error)] = errors.as_slice() else {
            anyhow::bail!("{value:?}: one rule answered under dialog.rule/error: {errors:?}");
        };
        assert_eq!(
            *rule, earlier,
            "{value:?}: the error is the body's entity's"
        );
        assert!(error.starts_with("ill-typed: "), "{value:?}: {error}");
        let invalid = diagnosed(&branch, session, "dialog.rule/invalid").await?;
        let [(rule, reason)] = invalid.as_slice() else {
            anyhow::bail!("{value:?}: one body answered under dialog.rule/invalid: {invalid:?}");
        };
        assert_eq!(
            *rule, earlier,
            "{value:?}: the reason is the body's entity's"
        );
        assert_eq!(
            reason.strip_prefix("undecodable: "),
            error.strip_prefix("ill-typed: "),
            "{value:?}: both give the analysis's reason"
        );
    }
    Ok(())
}

/// What `branch` answers under the rule diagnostic `attribute`
/// (`dialog.rule/error` or `dialog.rule/invalid`): each rule's entity and
/// its text, sorted by rule.
pub(super) async fn diagnosed<S: PeerSpace>(
    branch: &crate::Branch,
    session: &Peer<S, Session>,
    attribute: &str,
) -> Result<Vec<(Entity, String)>> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("text".into(), Term::var("text"));
    let rows = branch
        .query()
        .select(ConceptQuery {
            predicate: serde_json::from_value(serde_json::json!({ "with": {
                "text": { "the": attribute, "as": "text:" }
            }}))?,
            terms,
        })
        .perform(session)
        .try_vec()
        .await?;
    let mut listed: Vec<(Entity, String)> = rows
        .iter()
        .filter_map(|row| match row.source().value_of("text")? {
            Value::String(text) => Some((row.entity().clone(), text.clone())),
            _ => None,
        })
        .collect();
    listed.sort();
    Ok(listed)
}

#[dialog_common::test]
async fn it_lists_a_body_with_a_refused_bound_as_undecodable_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    refused_bound_scenario(&session, &peer).await
}

/// Native only, as above; the web run of
/// `it_lists_a_body_with_a_refused_bound_as_undecodable_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_lists_a_body_with_a_refused_bound_as_undecodable_on_a_filesystem_branch() -> Result<()>
{
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    refused_bound_scenario(&session, &peer).await
}

/// The values the infinite-bound scenario derives from.
fn infinite_bound_values() -> Vec<Value> {
    vec![
        Value::SignedInt(-3),
        Value::SignedInt(7),
        Value::UnsignedInt(7),
        Value::Float(7.5),
        Value::String("a".into()),
    ]
}

/// A branch holding `bodies`, each the only fact under its entity, beside
/// [`infinite_bound_values`], each of its own thing, and, when `installed`
/// is given, that rule installed as this release installs it.
async fn landed<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    bodies: &[(Entity, Vec<u8>)],
    installed: Option<&DeductiveRule>,
) -> Result<Repository<dialog_credentials::Credential>> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    if let Some(rule) = installed {
        branch
            .transaction()
            .assert(rule)
            .commit()
            .publish()
            .perform(session)
            .await?;
    }
    let mut changes = Changes::new();
    for (entity, bytes) in bodies {
        AttributeStatement {
            the: Relation::from(source_attr()),
            of: entity.clone(),
            is: Value::Bytes(bytes.clone()),
            cardinality: Some(Cardinality::Many),
        }
        .assert(&mut changes);
    }
    for value in infinite_bound_values() {
        AttributeStatement {
            the: Relation::from("demo.t/value".parse::<CorpusRelation>()?),
            of: Entity::new()?,
            is: value,
            cardinality: Some(Cardinality::Many),
        }
        .assert(&mut changes);
    }
    arrive(&branch, session, changes).await?;
    branch.refresh(session).await?;
    Ok(repo)
}

/// The values `rule` derives on the branch, sorted by spelling.
async fn derived<S: PeerSpace>(
    repo: &Repository<dialog_credentials::Credential>,
    session: &Peer<S, Session>,
    rule: &DeductiveRule,
) -> Result<Vec<Value>> {
    let mut values: Vec<Value> = kept(repo, session, rule)
        .await?
        .into_iter()
        .map(|(_, value)| value)
        .collect();
    values.sort_by_key(|value| format!("{value:?}"));
    Ok(values)
}

/// A body the release before this one stored with an integer type bounded
/// by the infinity at the end of a side (`<= inf`, `>= -inf`) is the rule
/// `{int}`: `upgrade_rules` reinstalls it under `{int}`'s identity, in
/// `{int}`'s body, and it derives what `{int}` derives. Beside it:
///
/// - the body that release stored for `{int}` itself, under another
///   entity: both move to the one identity, each listed under
///   `reinstalled`, one body stored, and no row lost or doubled;
/// - `{int}` already installed by this release: the earlier body moves
///   onto it, and still one body is stored there.
///
/// A second upgrade writes nothing.
async fn infinite_bound_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let int = demanding(serde_json::json!({ "type": { "int": {} } }))?;
    let fresh = landed(session, peer, &[], Some(&int)).await?;
    let rows = derived(&fresh, session, &int).await?;
    assert!(!rows.is_empty(), "{{int}} derives: {rows:?}");

    let at_most = bounded_before(1 << 3, "upper", &Value::Float(f64::INFINITY))?;
    let at_least = bounded_before(1 << 3, "lower", &Value::Float(f64::NEG_INFINITY))?;
    let plain: (Entity, Vec<u8>) = (INTEGER_BEFORE.0.parse()?, unhex(INTEGER_BEFORE.1));
    let bounded = Entity::new()?;
    for (label, bodies, installed) in [
        ("<= inf", vec![(bounded.clone(), at_most.clone())], None),
        (">= -inf", vec![(bounded.clone(), at_least)], None),
        (
            "<= inf beside {int}",
            vec![(bounded.clone(), at_most.clone()), plain.clone()],
            None,
        ),
        (
            "<= inf onto {int} installed",
            vec![(bounded.clone(), at_most.clone())],
            Some(&int),
        ),
    ] {
        let repo = landed(session, peer, &bodies, installed).await?;
        let branch = repo.branch("main").load().perform(session).await?;
        let upgraded = branch.upgrade_rules().perform(session).await?;
        let mut reinstalled = upgraded.reinstalled.clone();
        reinstalled.sort_by_key(|(from, _)| from.to_string());
        let mut expected: Vec<(Entity, Entity)> = bodies
            .iter()
            .map(|(from, _)| (from.clone(), int.this()))
            .collect();
        expected.sort_by_key(|(from, _)| from.to_string());
        assert_eq!(reinstalled, expected, "{label}: each moves to {{int}}");
        assert!(
            upgraded.undecodable.is_empty() && upgraded.unmapped.is_empty(),
            "{label}: {upgraded:?}"
        );
        assert_eq!(
            sources(&repo, session, &int.this()).await?,
            vec![int.stored()],
            "{label}: one body, {{int}}'s"
        );
        let branch = repo.branch("main").load().perform(session).await?;
        for (from, _) in &bodies {
            assert_eq!(
                rule_facts(&branch, session, from).await?,
                Vec::new(),
                "{label}: nothing left where it was"
            );
        }
        assert_eq!(
            derived(&repo, session, &int).await?,
            rows,
            "{label}: {{int}}'s rows"
        );
        let before = branch.revision();
        let again = branch.upgrade_rules().perform(session).await?;
        assert_eq!(again, RulesUpgraded::default(), "{label}: nothing again");
        let branch = repo.branch("main").load().perform(session).await?;
        assert_eq!(branch.revision(), before, "{label}: and nothing written");
    }
    Ok(())
}

#[dialog_common::test]
async fn it_upgrades_a_type_bounded_by_an_infinity_to_the_unbounded_type_on_a_volatile_branch()
-> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    infinite_bound_scenario(&session, &peer).await
}

/// Native only, as above; the web run of
/// `it_upgrades_a_type_bounded_by_an_infinity_to_the_unbounded_type_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_upgrades_a_type_bounded_by_an_infinity_to_the_unbounded_type_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    infinite_bound_scenario(&session, &peer).await
}

/// A rule demanding its value be an integer, as the release before this
/// one stored it (format 4, `{"primitive": {"bits": 8}}`), and the entity
/// it stored it under, measured on that release.
const INTEGER_BEFORE: (&str, &str) = (
    "rule:44fdcPypQ5762BoH8M2e7wa8u1gWiwuVBfWjMsVJQno4",
    "a26472756c65a2647768656e82a2657768657265a2622330a1613fa1646e616d65627e306474686973a1613fa1646e616d65647468697366617373657274a16477697468a1622330a1637468656c64656d6f2e742f76616c7565a2657768657265a2626973a1697072696d6974697665a1646269747308626f66a1613fa1646e616d65627e3066617373657274647479706566646564756365a16477697468a1627e30a1637468656b64656d6f2e742f6b65707466666f726d617404",
);

/// A rule demanding its value be a natural below the integer 0, as the
/// release before this one stored it, and the entity it stored it under,
/// measured on that release. That release admitted every natural by it;
/// this one writes the bound as the natural 0 and refuses the rule, since
/// no natural lies below it.
const NATURAL_BELOW_ZERO_BEFORE: (&str, &str) = (
    "rule:DzniYNqgcBT3hCzTYf6Fh1ugUPHutMrrtXRYYZGX223R",
    "a26472756c65a2647768656e82a2657768657265a2622330a1613fa1646e616d65627e306474686973a1613fa1646e616d65647468697366617373657274a16477697468a1622330a1637468656c64656d6f2e742f76616c7565a2657768657265a2626973a167726566696e656482a1646269747304a168696e74657276616ca2657570706572a267656e636f64656490188000000000000000000000000000000069696e636c7573697665f46a76616c75655f7479706568696e74656765723a626f66a1613fa1646e616d65627e3066617373657274647479706566646564756365a16477697468a1627e30a1637468656b64656d6f2e742f6b65707466666f726d617404",
);

/// A branch holds, as the release before this one stored them with their
/// indexes, a rule demanding an integer and one demanding a natural below
/// the integer 0, which this release refuses. `upgrade_rules` re-homes the
/// first, which fires, lists the second under `undecodable` and leaves its
/// body and indexes where they are; a second upgrade writes nothing.
async fn one_refused_body_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let integer = demanding(serde_json::json!({ "type": { "int": {} } }))?;
    assert!(
        demanding(serde_json::json!({ "type": { "uint": {} }, "<": { "integer:": 0 } })).is_err(),
        "no natural lies below 0, so the rule is refused here"
    );
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let mut changes = Changes::new();
    for (entity, body) in [INTEGER_BEFORE, NATURAL_BELOW_ZERO_BEFORE] {
        let of: Entity = entity.parse()?;
        for (the, is) in [
            (
                "dialog.rule/conclusion",
                Value::Entity(integer.conclusion().this()),
            ),
            (
                "dialog.rule/derives",
                Value::Entity("on:demo.t/kept".parse()?),
            ),
            (
                "dialog.rule/reads",
                Value::Entity("on:demo.t/value".parse()?),
            ),
            ("dialog.rule/source", Value::Bytes(unhex(body))),
        ] {
            AttributeStatement {
                the: Relation::from(the.parse::<CorpusRelation>()?),
                of: of.clone(),
                is,
                cardinality: Some(Cardinality::Many),
            }
            .assert(&mut changes);
        }
    }
    let (minus, plus) = (Entity::new()?, Entity::new()?);
    for (of, is) in [
        (&minus, Value::SignedInt(-3)),
        (&plus, Value::SignedInt(4)),
        (&Entity::new()?, Value::String("four".into())),
    ] {
        AttributeStatement {
            the: Relation::from("demo.t/value".parse::<CorpusRelation>()?),
            of: of.clone(),
            is,
            cardinality: Some(Cardinality::Many),
        }
        .assert(&mut changes);
    }
    arrive(&branch, session, changes).await?;
    branch.refresh(session).await?;
    let refused: Entity = NATURAL_BELOW_ZERO_BEFORE.0.parse()?;
    let refused_facts = rule_facts(&branch, session, &refused).await?;
    assert_eq!(refused_facts.len(), 4, "a body and three indexes");

    let upgraded = branch.upgrade_rules().perform(session).await?;
    assert_eq!(
        upgraded.reinstalled,
        vec![(INTEGER_BEFORE.0.parse()?, integer.this())],
        "{upgraded:?}"
    );
    assert_eq!(upgraded.undecodable, vec![refused.clone()], "{upgraded:?}");
    assert!(upgraded.rewritten.is_empty(), "{upgraded:?}");
    assert!(upgraded.unmapped.is_empty(), "{upgraded:?}");
    assert!(upgraded.revision.is_some(), "the upgrade committed");
    let branch = repo.branch("main").load().perform(session).await?;
    assert_eq!(
        rule_facts(&branch, session, &refused).await?,
        refused_facts,
        "the refused body and its indexes stay as they were"
    );
    assert_eq!(
        rule_facts(&branch, session, &INTEGER_BEFORE.0.parse()?).await?,
        Vec::<Fact>::new(),
        "nothing is left under the re-homed rule's earlier entity"
    );
    let mut derived = kept(&repo, session, &integer).await?;
    derived.sort_by_key(|(_, value)| format!("{value:?}"));
    assert_eq!(
        derived,
        vec![(minus, Value::SignedInt(-3)), (plus, Value::SignedInt(4))],
        "the re-homed rule fires"
    );

    let before = branch.revision();
    let again = branch.upgrade_rules().perform(session).await?;
    assert_eq!(
        again,
        RulesUpgraded {
            undecodable: vec![refused],
            ..RulesUpgraded::default()
        },
        "a second upgrade lists the refused body again and writes nothing"
    );
    let branch = repo.branch("main").load().perform(session).await?;
    assert_eq!(
        branch.revision(),
        before,
        "the branch stands where it stood"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_upgrades_every_other_rule_beside_a_body_this_release_refuses_on_a_volatile_branch()
-> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    one_refused_body_scenario(&session, &peer).await
}

/// Native only, as above; the web run of
/// `it_upgrades_every_other_rule_beside_a_body_this_release_refuses_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_upgrades_every_other_rule_beside_a_body_this_release_refuses_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    one_refused_body_scenario(&session, &peer).await
}

/// A body the upgrade leaves where it is, beside one it moves.
#[derive(Debug, Clone, Copy)]
enum Left {
    /// [`NATURAL_BELOW_ZERO_BEFORE`], whose body as this release writes
    /// it a commit refuses: listed under `undecodable`.
    Refused,
    /// The `v0.4.0` rule reading over a chain of relations, which no
    /// rewriting reads with its meaning: listed under `unmapped`.
    Unmapped,
}

impl Left {
    /// The rule facts the release that stored the body wrote with it,
    /// the body among them.
    fn facts(self, integer: &DeductiveRule) -> Result<Vec<(String, Value)>> {
        match self {
            Left::Refused => Ok(vec![
                (
                    "dialog.rule/conclusion".into(),
                    Value::Entity(integer.conclusion().this()),
                ),
                (
                    "dialog.rule/derives".into(),
                    Value::Entity("on:demo.t/kept".parse()?),
                ),
                (
                    "dialog.rule/reads".into(),
                    Value::Entity("on:demo.t/value".parse()?),
                ),
                (
                    "dialog.rule/source".into(),
                    Value::Bytes(unhex(NATURAL_BELOW_ZERO_BEFORE.1)),
                ),
            ]),
            Left::Unmapped => {
                let fixture: serde_json::Value =
                    serde_json::from_str(include_str!("transaction/fixtures/v0.4.0.json"))?;
                let facts = fixture["rules"]["reach_from_contact"]["facts"]
                    .as_array()
                    .ok_or_else(|| anyhow::anyhow!("the captured facts"))?;
                facts
                    .iter()
                    .map(|fact| {
                        let the = fact["the"]
                            .as_str()
                            .ok_or_else(|| anyhow::anyhow!("an attribute"))?;
                        let is = &fact["is"];
                        let is = if let Some(bytes) = is["bytes"].as_str() {
                            Value::Bytes(unhex(bytes))
                        } else if let Some(entity) = is["entity"].as_str() {
                            Value::Entity(entity.parse()?)
                        } else {
                            anyhow::bail!("not a captured rule fact: {fact}")
                        };
                        Ok((the.to_string(), is))
                    })
                    .collect()
            }
        }
    }
}

/// The rule facts under `of`, each as its attribute and value, sorted.
async fn held<S: PeerSpace>(
    branch: &crate::Branch,
    session: &Peer<S, Session>,
    of: &Entity,
) -> Result<Vec<String>> {
    let mut held: Vec<String> = rule_facts(branch, session, of)
        .await?
        .into_iter()
        .map(|fact| format!("{} {:?}", fact.the, fact.is))
        .collect();
    held.sort();
    Ok(held)
}

/// The release before this one gave rules that differ only in the layer
/// they read one entity, so one entity may hold a body the upgrade moves
/// beside one it leaves where it is. Here one entity holds, each with its
/// indexes, the body the release before this one stored for the rule
/// demanding an integer, which moves, and the body `left`. `upgrade_rules`
/// reinstalls the first under its identity, where it fires, lists the
/// entity under the field `left` belongs in, and withdraws from the
/// entity the moved body alone: the body left and every index stay. A
/// second upgrade reports the same and writes nothing.
async fn shared_entity_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    left: Left,
) -> Result<()> {
    let integer = demanding(serde_json::json!({ "type": { "int": {} } }))?;
    let shared = Entity::new()?;
    let moved = Value::Bytes(unhex(INTEGER_BEFORE.1));
    let mut facts: Vec<(String, Value)> = vec![
        (
            "dialog.rule/conclusion".into(),
            Value::Entity(integer.conclusion().this()),
        ),
        (
            "dialog.rule/derives".into(),
            Value::Entity("on:demo.t/kept".parse()?),
        ),
        (
            "dialog.rule/reads".into(),
            Value::Entity("on:demo.t/value".parse()?),
        ),
        ("dialog.rule/source".into(), moved.clone()),
    ];
    facts.extend(left.facts(&integer)?);
    let mut changes = Changes::new();
    for (the, is) in facts {
        AttributeStatement {
            the: Relation::from(the.parse::<CorpusRelation>()?),
            of: shared.clone(),
            is,
            cardinality: Some(Cardinality::Many),
        }
        .assert(&mut changes);
    }
    let (minus, plus) = (Entity::new()?, Entity::new()?);
    for (of, is) in [(&minus, Value::SignedInt(-3)), (&plus, Value::SignedInt(4))] {
        AttributeStatement {
            the: Relation::from("demo.t/value".parse::<CorpusRelation>()?),
            of: of.clone(),
            is,
            cardinality: Some(Cardinality::Many),
        }
        .assert(&mut changes);
    }
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    arrive(&branch, session, changes).await?;
    branch.refresh(session).await?;
    let before = held(&branch, session, &shared).await?;
    let moved_fact = format!("{} {:?}", source_attr(), moved);
    assert!(before.contains(&moved_fact), "{left:?}: {before:?}");
    let expected: Vec<String> = before
        .iter()
        .filter(|fact| **fact != moved_fact)
        .cloned()
        .collect();

    let upgraded = branch.upgrade_rules().perform(session).await?;
    assert_eq!(
        upgraded.reinstalled,
        vec![(shared.clone(), integer.this())],
        "{left:?}: {upgraded:?}"
    );
    assert!(upgraded.rewritten.is_empty(), "{left:?}: {upgraded:?}");
    match left {
        Left::Refused => {
            assert_eq!(upgraded.undecodable, vec![shared.clone()], "{upgraded:?}");
            assert!(upgraded.unmapped.is_empty(), "{upgraded:?}");
        }
        Left::Unmapped => {
            assert!(upgraded.undecodable.is_empty(), "{upgraded:?}");
            assert!(
                matches!(
                    upgraded.unmapped.as_slice(),
                    [(of, why)] if *of == shared
                        && matches!(why.as_slice(), [Unmapped::Chain { .. }])
                ),
                "{upgraded:?}"
            );
        }
    }
    assert!(
        upgraded.revision.is_some(),
        "{left:?}: the upgrade committed"
    );
    let branch = repo.branch("main").load().perform(session).await?;
    assert_eq!(
        held(&branch, session, &shared).await?,
        expected,
        "{left:?}: the body left and every index stay, the moved body alone is withdrawn"
    );
    assert_eq!(
        sources(&repo, session, &integer.this()).await?,
        vec![integer.stored()],
        "{left:?}: the moved rule is under its identity, in the body this release writes"
    );
    let mut derived = kept(&repo, session, &integer).await?;
    derived.sort_by_key(|(_, value)| format!("{value:?}"));
    assert_eq!(
        derived,
        vec![(minus, Value::SignedInt(-3)), (plus, Value::SignedInt(4))],
        "{left:?}: the moved rule fires"
    );

    let revision = branch.revision();
    let again = branch.upgrade_rules().perform(session).await?;
    assert_eq!(
        again,
        RulesUpgraded {
            undecodable: upgraded.undecodable.clone(),
            unmapped: upgraded.unmapped.clone(),
            ..RulesUpgraded::default()
        },
        "{left:?}: a second upgrade reports the body left again and writes nothing"
    );
    let branch = repo.branch("main").load().perform(session).await?;
    assert_eq!(
        branch.revision(),
        revision,
        "{left:?}: the branch stands where it stood"
    );
    assert_eq!(held(&branch, session, &shared).await?, expected);
    Ok(())
}

#[dialog_common::test]
async fn it_keeps_a_refused_body_beside_one_that_moves_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    shared_entity_scenario(&session, &peer, Left::Refused).await
}

/// Native only, as above; the web run of
/// `it_keeps_a_refused_body_beside_one_that_moves_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_keeps_a_refused_body_beside_one_that_moves_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    shared_entity_scenario(&session, &peer, Left::Refused).await
}

#[dialog_common::test]
async fn it_keeps_an_unmapped_body_beside_one_that_moves_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    shared_entity_scenario(&session, &peer, Left::Unmapped).await
}

/// Native only, as above; the web run of
/// `it_keeps_an_unmapped_body_beside_one_that_moves_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_keeps_an_unmapped_body_beside_one_that_moves_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    shared_entity_scenario(&session, &peer, Left::Unmapped).await
}

/// What a rule demanding its value be an integer at least `bound`
/// derives from the values 7, -1 and -7 as integers and 7 and 0 as naturals,
/// each of its own thing, in the order of their spelling.
async fn kept_by_an_integer_bound<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    bound: i64,
) -> Result<Vec<Value>> {
    let rule = demanding(serde_json::json!({ "type": { "int": {} }, ">=": bound }))?;
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let mut transaction = branch.transaction().assert(&rule);
    for value in [
        Value::SignedInt(7),
        Value::SignedInt(-1),
        Value::SignedInt(-7),
        Value::UnsignedInt(7),
        Value::UnsignedInt(0),
    ] {
        transaction = transaction.assert(AttributeStatement {
            the: Relation::from("demo.t/value".parse::<CorpusRelation>()?),
            of: Entity::new()?,
            is: value,
            cardinality: Some(Cardinality::Many),
        });
    }
    transaction.commit().publish().perform(session).await?;
    let mut kept: Vec<Value> = kept(&repo, session, &rule)
        .await?
        .into_iter()
        .map(|(_, value)| value)
        .collect();
    kept.sort_by_key(|value| format!("{value:?}"));
    Ok(kept)
}

/// An integer type with a lower bound reads the integers, one stored as a
/// natural among them, whether the bound is negative or not
/// (dialog-db/dialog-db#1005). The bound itself holds no value back, a
/// type's interval being advisory: 0 is derived under `>= 5`, and -7 under
/// `>= -5`. A bound that is not negative does make what it reads a natural,
/// as a comparison that proves it so does, and -7 and -1 are read by
/// nothing for that.
#[dialog_common::test]
async fn it_reads_an_integer_type_whose_lower_bound_is_not_negative() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    for bound in [0, 5] {
        assert_eq!(
            kept_by_an_integer_bound(&session, &peer, bound).await?,
            vec![
                Value::UnsignedInt(0),
                Value::UnsignedInt(7),
                Value::UnsignedInt(7),
            ],
            "at least {bound}: the natural 0, below it or not, and either 7"
        );
    }
    assert_eq!(
        kept_by_an_integer_bound(&session, &peer, -5).await?,
        vec![
            Value::SignedInt(-1),
            Value::SignedInt(-7),
            Value::SignedInt(0),
            Value::SignedInt(7),
            Value::SignedInt(7),
        ],
        "at least -5: every value, a natural read as the integer"
    );
    Ok(())
}

/// `demo.t/value` typed an integer and bounded by a comparison premise of
/// its own, or by the bound its type states, derives the same: what the
/// comparison proves of the variable does not take it out of the type.
/// The order the premises are written in changes nothing.
#[dialog_common::test]
async fn it_reads_an_integer_type_beside_a_comparison_as_one_with_the_bound() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let value = || serde_json::json!({ "?": { "name": "value" } });
    let premises = [
        serde_json::json!({
            "assert": { "with": { "value": { "the": "demo.t/value" } } },
            "where": { "this": { "?": { "name": "this" } }, "value": value() }
        }),
        serde_json::json!({
            "assert": "type",
            "where": { "of": value(), "is": { "type": { "int": {} } } }
        }),
        serde_json::json!({ "assert": ">=", "where": { "of": value(), "with": 0 } }),
    ];
    let values = [
        Value::SignedInt(7),
        Value::SignedInt(-1),
        Value::UnsignedInt(7),
        Value::String("7".into()),
    ];
    let stated = demanding(serde_json::json!({ "type": { "int": {} }, ">=": 0 }))?;
    let expected = vec![Value::UnsignedInt(7), Value::UnsignedInt(7)];
    assert_eq!(
        derived_from(&session, &peer, &stated, &values).await?,
        expected
    );
    for order in [
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ] {
        let when: Vec<_> = order.iter().map(|at| premises[*at].clone()).collect();
        let rule: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
            "deduce": { "with": { "value": { "the": "demo.t/kept" } } },
            "when": when
        }))?;
        assert_eq!(
            derived_from(&session, &peer, &rule.compile()?, &values).await?,
            expected,
            "{order:?}"
        );
    }
    Ok(())
}

/// A stored integer is an integer whichever number type it was stored
/// under: a rule demanding one derives every integer, and a rule denied
/// one, by the same constraint under `unless`, none of them. The bound a
/// type states does not narrow what it is denied, a type's interval being
/// advisory.
///
/// A text is on the denied side alone, and 7.5 is on both: a rule demanding
/// an integer reads its field as one, 7.5 as 7, before it asks, while a rule
/// denied one asks of the 7.5 itself.
#[dialog_common::test]
async fn it_finds_an_integer_on_one_side_of_an_integer_type() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let values = [
        Value::SignedInt(7),
        Value::SignedInt(-7),
        Value::UnsignedInt(8),
        Value::Float(7.5),
        Value::String("7".into()),
    ];
    for kind in [
        serde_json::json!({ "type": { "int": {} } }),
        serde_json::json!({ "type": { "int": {} }, ">=": 5 }),
    ] {
        let rule: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
            "deduce": { "with": { "value": { "the": "demo.t/kept" } } },
            "when": [{
                "assert": { "with": { "value": { "the": "demo.t/value" } } },
                "where": {
                    "this": { "?": { "name": "this" } },
                    "value": { "?": { "name": "value" } }
                }
            }],
            "unless": [{
                "assert": "type",
                "where": { "of": { "?": { "name": "value" } }, "is": kind }
            }]
        }))?;
        assert_eq!(
            derived_from(&session, &peer, &rule.compile()?, &values).await?,
            vec![Value::Float(7.5), Value::String("7".into())],
            "{kind}"
        );
    }
    let demanded = demanding(serde_json::json!({ "type": { "int": {} } }))?;
    assert_eq!(
        derived_from(&session, &peer, &demanded, &values).await?,
        vec![
            Value::SignedInt(-7),
            Value::SignedInt(7),
            Value::SignedInt(7),
            Value::SignedInt(8),
        ]
    );
    Ok(())
}

/// Over a field declared `natural:` an integer type admits what the field
/// reads, bounded or not and beside a natural type, and denied it leaves
/// nothing: every natural is an integer.
#[dialog_common::test]
async fn it_counts_what_a_natural_field_reads_among_the_integers() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let int = || serde_json::json!({ "type": { "int": {} } });
    let uint = || serde_json::json!({ "type": { "uint": {} } });
    let of = |kind: serde_json::Value| {
        serde_json::json!({
            "assert": "type",
            "where": { "of": { "?": { "name": "value" } }, "is": kind }
        })
    };
    let values = [Value::UnsignedInt(7)];
    for (when, unless, admits) in [
        (vec![int()], vec![], true),
        (
            vec![serde_json::json!({ "type": { "int": {} }, ">=": -5 })],
            vec![],
            true,
        ),
        (
            vec![serde_json::json!({ "type": { "int": {} }, "<=": 9 })],
            vec![],
            true,
        ),
        (vec![int(), uint()], vec![], true),
        (vec![uint()], vec![int()], false),
    ] {
        let mut premises = vec![serde_json::json!({
            "assert": { "with": { "value": { "the": "demo.t/value", "as": "natural:" } } },
            "where": {
                "this": { "?": { "name": "this" } },
                "value": { "?": { "name": "value" } }
            }
        })];
        premises.extend(when.iter().cloned().map(of));
        let rule: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
            "deduce": { "with": { "value": { "the": "demo.t/kept" } } },
            "when": premises,
            "unless": unless.iter().cloned().map(of).collect::<Vec<_>>()
        }))?;
        let expected = if admits { values.to_vec() } else { vec![] };
        assert_eq!(
            derived_from(&session, &peer, &rule.compile()?, &values).await?,
            expected,
            "{when:?} unless {unless:?}"
        );
    }
    Ok(())
}

/// What `rule` derives from `values`, each of its own thing under
/// `demo.t/value`, sorted by spelling.
async fn derived_from<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    rule: &DeductiveRule,
    values: &[Value],
) -> Result<Vec<Value>> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let mut transaction = branch.transaction().assert(rule);
    for value in values {
        transaction = transaction.assert(AttributeStatement {
            the: Relation::from("demo.t/value".parse::<CorpusRelation>()?),
            of: Entity::new()?,
            is: value.clone(),
            cardinality: Some(Cardinality::Many),
        });
    }
    transaction.commit().publish().perform(session).await?;
    let mut derived: Vec<Value> = kept(&repo, session, rule)
        .await?
        .into_iter()
        .map(|(_, value)| value)
        .collect();
    derived.sort_by_key(|value| format!("{value:?}"));
    Ok(derived)
}

/// A rule reading `demo.t/value`, declared `attribute` (its `as`, or none),
/// into a variable typed `kind` in the premise itself (or untyped), and
/// comparing it `< 0` in a premise of its own.
fn below_zero(attribute: Option<&str>, kind: Option<&str>) -> Result<DeductiveRule> {
    let mut read = serde_json::json!({ "the": "demo.t/value" });
    if let Some(attribute) = attribute {
        read["as"] = serde_json::json!(attribute);
    }
    let mut value = serde_json::json!({ "name": "value" });
    if let Some(kind) = kind {
        value["type"] = serde_json::json!({ "type": { kind: {} } });
    }
    let rule: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
        "deduce": { "with": { "value": { "the": "demo.t/kept" } } },
        "when": [
            {
                "assert": { "with": { "value": read } },
                "where": {
                    "this": { "?": { "name": "this" } },
                    "value": { "?": value }
                }
            },
            { "assert": "<", "where": { "of": { "?": { "name": "value" } }, "with": 0 } }
        ]
    }))?;
    Ok(rule.compile()?)
}

/// A comparison is a premise, not a type's bound: a variable typed `uint`
/// or `int` compared `< 0` is not an empty interval, and the rule
/// compiles. Over -3, 0 and 7 (each as an integer, and 0 and 7 as
/// naturals too) each derives what the comparison keeps of what the
/// premise reads:
///
/// - a variable typed `int` keeps -3;
/// - a variable typed `uint` keeps -3 as well: the type a variable is
///   given where an attribute premise binds it holds back no value the
///   attribute holds (the release before named types read such a premise
///   so too: its typed premises derive every value), so the comparison
///   alone filters, and -3 is below zero;
/// - an attribute declared `natural:` reads naturals alone, and keeps
///   nothing.
#[dialog_common::test]
async fn it_compiles_a_typed_variable_compared_below_zero() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let values = [
        Value::SignedInt(-3),
        Value::SignedInt(0),
        Value::SignedInt(7),
        Value::UnsignedInt(0),
        Value::UnsignedInt(7),
    ];
    let int = below_zero(None, Some("int"))?;
    assert_eq!(
        derived_from(&session, &peer, &int, &values).await?,
        vec![Value::SignedInt(-3)],
        "an integer below zero"
    );
    let uint = below_zero(None, Some("uint"))?;
    assert_eq!(
        derived_from(&session, &peer, &uint, &values).await?,
        vec![Value::SignedInt(-3)],
        "the variable's type holds back no value the attribute holds"
    );
    let natural = below_zero(Some("natural:"), None)?;
    assert_eq!(
        derived_from(&session, &peer, &natural, &values).await?,
        Vec::<Value>::new(),
        "no natural is below zero"
    );
    Ok(())
}

/// A type's bounds hold back no row: the interval is information for the
/// planner, and the comparison premises are what filter. A `type`
/// constraint `{int} <= 5` admits 7, as `{int}` does.
#[dialog_common::test]
async fn it_admits_a_value_past_a_type_bound() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let values = [Value::SignedInt(3), Value::SignedInt(7)];
    let bounded = demanding(serde_json::json!({ "type": { "int": {} }, "<=": 5 }))?;
    let plain = demanding(serde_json::json!({ "type": { "int": {} } }))?;
    let admitted = derived_from(&session, &peer, &plain, &values).await?;
    assert_eq!(admitted, values.to_vec(), "{{int}} admits both");
    assert_eq!(
        derived_from(&session, &peer, &bounded, &values).await?,
        admitted,
        "{{int}} <= 5 admits 7 too"
    );
    Ok(())
}

/// A deductive rule concluding an attribute of the reserved `dialog.`
/// namespace, a branch's own report `dialog.rule/invalid`, would forge
/// what every reader of it sees. Written by this replica it is refused at
/// the commit, `CommitError::InvalidRule` with `RuleError::Reserved`, and
/// nothing is written. Written by a peer it arrives past that check: the
/// branch opens, the rule answers nothing, so a reader of
/// `dialog.rule/invalid` sees no row of its making, only the report that
/// sets it aside, with its reason; a rule beside it and an unrelated read
/// answer as before.
async fn reserved_conclusion_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    use crate::CommitError;
    use crate::rules::error::RuleError;
    use futures_util::TryStreamExt as _;
    let deduced = |the: &str| -> Result<DeductiveRule> {
        Ok(serde_json::from_value(serde_json::json!({
            "deduce": { "with": { "text": { "the": the, "as": "text:" } } },
            "when": [{
                "assert": { "with": { "title": { "the": "doc/title", "as": "text:" } } },
                "where": {
                    "this": { "?": { "name": "this" } },
                    "title": { "?": { "name": "text" } }
                }
            }]
        }))?)
    };
    let forging = deduced("dialog.rule/invalid")?;
    let beside = deduced("derived/heading")?;
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let doc: Entity = "doc:1".parse()?;
    branch
        .transaction()
        .assert(
            dialog_query::the!("doc/title")
                .of(doc.clone())
                .is("hello".to_string()),
        )
        .assert(&beside)
        .commit()
        .publish()
        .perform(session)
        .await?;
    branch.refresh(session).await?;

    // This replica's own commit is refused where its author can act.
    let before = branch.revision();
    let refused = branch
        .transaction()
        .assert(&forging)
        .commit()
        .publish()
        .perform(session)
        .await;
    assert!(
        matches!(
            &refused,
            Err(CommitError::InvalidRule { reason: RuleError::Reserved { attribute }, .. })
                if attribute == "dialog.rule/invalid"
        ),
        "{refused:?}"
    );
    assert_eq!(branch.revision(), before, "nothing is written");
    assert!(
        rule_facts(&branch, session, &forging.this())
            .await?
            .is_empty(),
        "no fact of the rule is written"
    );

    // A peer's arrives already written.
    let mut changes = Changes::new();
    (&forging).assert(&mut changes);
    arrive(&branch, session, changes).await?;
    branch.refresh(session).await?;
    let reopened = repo.branch("main").open().perform(session).await?;
    let invalid = diagnosed(&reopened, session, "dialog.rule/invalid").await?;
    let [(rule, reason)] = invalid.as_slice() else {
        anyhow::bail!("one row under dialog.rule/invalid, the report: {invalid:?}");
    };
    assert_eq!(
        *rule,
        forging.this(),
        "the report is the rule's: {invalid:?}"
    );
    assert!(
        reason.starts_with("reserved: ") && reason.contains("dialog.rule/invalid"),
        "{reason}"
    );
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("text".into(), Term::var("text"));
    let headings = reopened
        .query()
        .select(ConceptQuery {
            predicate: serde_json::from_value(serde_json::json!({ "with": {
                "text": { "the": "derived/heading", "as": "text:" }
            }}))?,
            terms,
        })
        .perform(session)
        .try_vec()
        .await?;
    assert_eq!(
        headings.len(),
        1,
        "the rule beside it answers: {headings:?}"
    );
    assert_eq!(
        reopened
            .claims()
            .select(dialog_corpus::Selector::new().of(doc.clone()))
            .to_owned()
            .perform(session)
            .await?
            .try_collect::<Vec<Fact>>()
            .await?
            .len(),
        1,
        "an unrelated read answers as before"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_sets_aside_a_peers_rule_concluding_a_reserved_attribute_on_a_volatile_branch()
-> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    reserved_conclusion_scenario(&session, &peer).await
}

/// Native only: a filesystem needs a directory; the web run of
/// `it_sets_aside_a_peers_rule_concluding_a_reserved_attribute_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_sets_aside_a_peers_rule_concluding_a_reserved_attribute_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    reserved_conclusion_scenario(&session, &peer).await
}

/// A deduction concluding into a channel, `channel:` or a named one: a
/// channel fact lasts one invocation, and a deduction holds while its
/// premises hold. No definition says it, so its author is refused where it
/// is compiled. One made without a definition is refused at the commit,
/// `CommitError::InvalidRule`, and nothing is written. A peer's arrives
/// already written: pulled, the
/// replica opens, reports the rule's own error under `dialog.rule/invalid`
/// and `dialog.rule/error`, the channel's consumer receives no fact from
/// it, a deduction beside it still answers and an unrelated read answers
/// as before.
async fn channel_conclusion_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    use crate::rules::error::{RuleError, judge};
    for name in ["channel:", "channel:outbox"] {
        let layer: Entity = name.parse()?;
        let descriptor: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
            "deduce": { "with": { "text": { "the": "mail/body", "as": "text:", "in": name } } },
            "when": [{
                "assert": { "with": { "title": { "the": "doc/title", "as": "text:" } } },
                "where": {
                    "this": { "?": { "name": "this" } },
                    "title": { "?": { "name": "text" } }
                }
            }]
        }))?;
        let compiled = descriptor.clone().compile();
        assert!(
            matches!(&compiled, Err(dialog_query::TypeError::NoDefinition { why, .. }) if why.to_string().contains("channel")),
            "{name}: {compiled:?}"
        );
        let rule = descriptor.compile_unstored()?;
        let id = rule.this();
        let reason = judge(&id, &rule.stored()).expect_err("no rule");
        assert!(
            matches!(&reason, RuleError::IllTyped { reason } if reason.contains("channel")),
            "{name}: {reason:?}"
        );

        let beside: DeductiveRule = serde_json::from_value(serde_json::json!({
            "deduce": { "with": { "text": { "the": "derived/heading", "as": "text:" } } },
            "when": [{
                "assert": { "with": { "title": { "the": "doc/title", "as": "text:" } } },
                "where": {
                    "this": { "?": { "name": "this" } },
                    "title": { "?": { "name": "text" } }
                }
            }]
        }))?;

        let repo = test_repo(operator, peer).await;
        // This replica's own commit of the rule is refused where its
        // author can act, and writes nothing.
        let local = repo.branch("main").open().perform(operator).await?;
        local
            .transaction()
            .assert(&beside)
            .commit()
            .publish()
            .perform(operator)
            .await?;
        local.refresh(operator).await?;
        let before = local.revision();
        let refused = local
            .transaction()
            .assert(&rule)
            .commit()
            .publish()
            .perform(operator)
            .await;
        assert!(
            matches!(
                &refused,
                Err(crate::CommitError::InvalidRule { reason: found, .. }) if *found == reason
            ),
            "{name}: {refused:?}"
        );
        assert_eq!(local.revision(), before, "{name}: nothing is written");
        assert!(
            rule_facts(&local, operator, &id).await?.is_empty(),
            "{name}: no fact of the rule is written"
        );

        let remote = repo.branch("remote").open().perform(operator).await?;
        let mut changes = Changes::new();
        (&rule).assert(&mut changes);
        arrive(&remote, operator, changes).await?;
        local
            .pull(crate::Download::MinimalRanges)
            .from(&remote)
            .perform(operator)
            .await?;

        let reopened = repo.branch("main").open().perform(operator).await?;
        let stack = reopened.stack().perform(operator).await?;
        let mut arrivals = stack.arrivals_rows(&layer).expect("a channel");
        let doc: Entity = "doc:1".parse()?;
        stack
            .assert(
                dialog_query::the!("doc/title")
                    .of(doc.clone())
                    .is("hello".to_owned()),
            )
            .perform(operator)
            .await?;
        let invalid = reason.invalid_reason().expect("an error of its own");
        for (attribute, said) in [
            ("dialog.rule/invalid", invalid),
            ("dialog.rule/error", reason.to_string()),
        ] {
            assert_eq!(
                diagnosed(stack.primary(), operator, attribute).await?,
                vec![(id.clone(), said)],
                "{attribute}"
            );
        }
        assert!(arrivals.rows().is_empty(), "{layer}");
        let claims = stack
            .primary()
            .claims()
            .select(dialog_corpus::Selector::new().of(doc))
            .to_owned()
            .perform(operator)
            .await?;
        use futures_util::TryStreamExt as _;
        let facts: Vec<Fact> = claims.try_collect().await?;
        assert_eq!(
            facts.len(),
            1,
            "{name}: an unrelated read answers as before"
        );
        assert_eq!(facts[0].is, Value::String("hello".into()));
        let mut terms = Parameters::new();
        terms.insert("this".into(), Term::var("this"));
        terms.insert("text".into(), Term::var("text"));
        let headings = stack
            .primary()
            .query()
            .select(ConceptQuery {
                predicate: serde_json::from_value(serde_json::json!({ "with": {
                    "text": { "the": "derived/heading", "as": "text:" }
                }}))?,
                terms,
            })
            .perform(operator)
            .try_vec()
            .await?;
        assert_eq!(
            headings.len(),
            1,
            "{name}: the deduction beside it answers: {headings:?}"
        );
    }
    Ok(())
}

#[dialog_common::test]
async fn it_reports_a_peers_channel_conclusion_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    channel_conclusion_scenario(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reports_a_peers_channel_conclusion_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    channel_conclusion_scenario(&session, &peer).await
}
