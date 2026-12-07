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
use dialog_corpus::{Changes, Entity, Fact, Statement as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::{AttributeStatement, Cardinality, InductiveRule, Relation};

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};
use crate::rules::source_attr;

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
/// it, with the body this release writes, withdraws every rule fact from
/// the entity it was under, and a command flips the item. A second
/// upgrade finds nothing.
async fn upgraded_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let rule: InductiveRule = toggle(Some("control:"))?;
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
            cause: None,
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
        vec![Value::Bytes(rule.encode())],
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

#[dialog_common::test]
async fn it_reinstalls_a_rule_stored_with_type_bits_under_its_named_identity_on_a_volatile_branch()
-> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    upgraded_scenario(&session, &peer).await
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
    upgraded_scenario(&session, &peer).await
}
