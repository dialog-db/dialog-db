//! The layer a rule reads is part of its identity.
//!
//! A toggle is an inductive rule: a command names an item, and the rule
//! asserts the item's `done` negated. Its command premise reads the
//! command in `channel:`, where a dispatched claim lands, in `memory:`,
//! or in any layer. Before the layer was part of a rule's identity the
//! three spellings shared one entity, so installing the `channel:` and
//! the `memory:` reader on one branch stored two bodies under it, and a
//! command flipped nothing. Here each is its own rule, the `channel:`
//! reader fires beside the other, and `Branch::upgrade_rules` splits two
//! bodies an earlier release stored under one entity into their own.
//! Run on the volatile and the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Changes, Entity, Fact, Relation as CorpusRelation, Selector, Value};
use dialog_corpus::{Statement as _, selector::Constrained};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::query::Output as _;
use dialog_query::rule::body::{BodyError, PATTERN_FORMAT, format_of};
use dialog_query::rule::{DeductiveRuleDescriptor, InductiveRuleDescriptor};
use dialog_query::{
    AttributeStatement, Cardinality, ConceptDescriptor, ConceptQuery, DeductiveRule,
    EvaluationError, InductiveRule, Parameters, Relation, Term, TypeError,
};
use futures_util::TryStreamExt as _;

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};
use crate::rules::source_attr;
use crate::{Branch, Repository};

const DONE: &str = "demo.grocery/done";
const TOGGLE: &str = "demo.grocery.toggle/item";

fn relation(the: &str) -> Relation {
    Relation::from(the.parse::<CorpusRelation>().expect("a relation"))
}

/// The toggle reading its command in `layer`, or in any layer with none.
pub(super) fn toggle(layer: Option<&str>) -> Result<InductiveRule> {
    let mut command = serde_json::json!({ "the": TOGGLE, "as": "entity:" });
    if let Some(layer) = layer {
        command["in"] = layer.into();
    }
    let rule: InductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
        "assert!": { "with": { "flipped": { "the": DONE, "as": "boolean:" } } },
        "when": [
            {
                "assert": { "with": { "item": command } },
                "where": { "this": { "?": {} }, "item": { "?": { "name": "this" } } }
            },
            {
                "assert": { "with": { "done": { "the": DONE, "as": "boolean:" } } },
                "where": {
                    "this": { "?": { "name": "this" } },
                    "done": { "?": { "name": "done" } }
                }
            },
            {
                "assert": "boolean/not",
                "where": {
                    "value": { "?": { "name": "done" } },
                    "is": { "?": { "name": "flipped" } }
                }
            }
        ]
    }))?;
    Ok(rule.compile()?)
}

/// The claim that `item` is `done`.
fn done(item: &Entity, done: bool) -> AttributeStatement {
    AttributeStatement {
        the: relation(DONE),
        of: item.clone(),
        is: Value::Boolean(done),
        cardinality: Some(Cardinality::One),
    }
}

/// A command naming `item`, under a command entity of its own.
fn command(item: &Entity) -> Result<AttributeStatement> {
    Ok(AttributeStatement {
        the: relation(TOGGLE),
        of: Entity::new()?,
        is: Value::Entity(item.clone()),
        cardinality: Some(Cardinality::One),
    })
}

/// The `done` claims of `item` the branch holds.
async fn done_of<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    item: &Entity,
) -> Result<Vec<Value>> {
    let facts: Vec<Fact> = branch
        .claims()
        .select(Selector::new().the(DONE.parse()?).of(item.clone()))
        .to_owned()
        .perform(session)
        .await?
        .try_collect()
        .await?;
    Ok(facts.into_iter().map(|fact| fact.is).collect())
}

/// The bodies stored under `rule`, from the branch loaded afresh.
pub(super) async fn sources<S: PeerSpace>(
    repo: &Repository<dialog_credentials::Credential>,
    session: &Peer<S, Session>,
    rule: &Entity,
) -> Result<Vec<Value>> {
    let branch = repo.branch("main").load().perform(session).await?;
    let selector: Selector<Constrained> = Selector::new().of(rule.clone()).the(source_attr());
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

/// Every `dialog.rule/*` fact the branch holds of `rule`.
pub(super) async fn rule_facts<S: PeerSpace>(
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

/// Installs `rules` on `branch`, each in a commit of its own.
pub(super) async fn install<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    rules: &[&InductiveRule],
) -> Result<()> {
    for rule in rules {
        branch
            .transaction()
            .assert(*rule)
            .commit()
            .publish()
            .perform(session)
            .await?;
    }
    Ok(())
}

/// Commits `item` not done, then dispatches a command naming it, and
/// answers what `done` the item holds after each of two commands.
pub(super) async fn toggled<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
) -> Result<[Vec<Value>; 2]> {
    let item = Entity::new()?;
    branch
        .transaction()
        .assert(done(&item, false))
        .commit()
        .publish()
        .perform(session)
        .await?;
    let mut after = [Vec::new(), Vec::new()];
    for held in &mut after {
        branch
            .transaction()
            .dispatch(command(&item)?)
            .commit()
            .publish()
            .perform(session)
            .await?;
        *held = done_of(branch, session, &item).await?;
    }
    Ok(after)
}

/// The three spellings of the toggle are three rules: installed on one
/// branch, each is stored under its own entity, with its own body and
/// nothing else's.
async fn three_spellings_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let channel = toggle(Some("channel:"))?;
    let any = toggle(None)?;
    let memory = toggle(Some("memory:"))?;
    let entities = [channel.this(), any.this(), memory.this()];
    assert_ne!(entities[0], entities[1], "channel: and any layer");
    assert_ne!(entities[0], entities[2], "channel: and memory:");
    assert_ne!(entities[1], entities[2], "any layer and memory:");
    install(&branch, session, &[&channel, &any, &memory]).await?;
    for rule in [&channel, &any, &memory] {
        assert_eq!(
            sources(&repo, session, &rule.this()).await?,
            vec![Value::Bytes(rule.encode())],
            "{}: its own body, and only it",
            rule.this()
        );
    }
    Ok(())
}

/// With the `channel:` reader and the `memory:` reader installed on one
/// branch, each keeps its own body, and a command, which lands in
/// `channel:`, is read by the `channel:` reader: it flips the item, and
/// the next command flips it back.
async fn two_readers_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let channel = toggle(Some("channel:"))?;
    let memory = toggle(Some("memory:"))?;
    install(&branch, session, &[&channel, &memory]).await?;
    for rule in [&channel, &memory] {
        assert_eq!(
            sources(&repo, session, &rule.this()).await?,
            vec![Value::Bytes(rule.encode())],
            "{}: its own body, and only it",
            rule.this()
        );
    }
    assert_eq!(
        toggled(&branch, session).await?,
        [vec![Value::Boolean(true)], vec![Value::Boolean(false)]],
        "each command flips the item"
    );
    Ok(())
}

/// The `channel:` reader and the `memory:` reader as the release before
/// this one stored them: both under the one entity it gave them, the
/// entity of the reader of any layer, with every rule fact a current
/// install writes, which holds nothing of the entity. With `beside`, the
/// reader of any layer is stored there too, where it belongs. Landed as a
/// replica on that release holds them, they are bodies under one entity,
/// and without the reader of any layer a command flips nothing.
/// `upgrade_rules` stores each layered reader under its own identity,
/// leaves the reader of any layer where it is and withdraws every other
/// rule fact from the shared entity, and a command flips the item. A
/// second upgrade finds nothing.
async fn upgraded_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    beside: bool,
) -> Result<()> {
    let channel = toggle(Some("channel:"))?;
    let memory = toggle(Some("memory:"))?;
    let any = toggle(None)?;
    let shared = any.this();
    let mut stored = vec![&channel, &memory];
    if beside {
        stored.push(&any);
    }

    // What a current install writes for each, re-keyed to the shared
    // entity.
    let scratch = test_repo(session, peer).await;
    let scratch = scratch.branch("main").open().perform(session).await?;
    install(&scratch, session, &stored).await?;
    let mut changes = Changes::new();
    for rule in &stored {
        let facts = rule_facts(&scratch, session, &rule.this()).await?;
        assert!(
            facts.iter().any(|fact| fact.the == source_attr()),
            "{}: installed with its body",
            rule.this()
        );
        for fact in facts {
            AttributeStatement {
                the: Relation::from(fact.the),
                of: shared.clone(),
                is: fact.is,
                cardinality: Some(Cardinality::Many),
            }
            .assert(&mut changes);
        }
    }

    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    arrive(&branch, session, changes).await?;
    branch.refresh(session).await?;
    assert_eq!(
        sources(&repo, session, &shared).await?.len(),
        stored.len(),
        "every body under the shared entity"
    );
    if !beside {
        assert_eq!(
            toggled(&branch, session).await?,
            [vec![Value::Boolean(false)], vec![Value::Boolean(false)]],
            "no command flips the item before the upgrade"
        );
    }

    let upgraded = branch.upgrade_rules().perform(session).await?;
    for rule in [&channel, &memory] {
        assert!(
            upgraded
                .reinstalled
                .contains(&(shared.clone(), rule.this())),
            "{}: reinstalled under its identity: {upgraded:?}",
            rule.this()
        );
        assert_eq!(
            sources(&repo, session, &rule.this()).await?,
            vec![Value::Bytes(rule.encode())],
            "{}: its own body, and only it",
            rule.this()
        );
    }
    assert_eq!(upgraded.reinstalled.len(), 2, "{upgraded:?}");
    assert!(upgraded.rewritten.is_empty(), "{upgraded:?}");
    assert!(upgraded.undecodable.is_empty(), "{upgraded:?}");
    assert!(upgraded.unmapped.is_empty(), "{upgraded:?}");
    if beside {
        assert_eq!(
            sources(&repo, session, &shared).await?,
            vec![Value::Bytes(any.encode())],
            "the reader of any layer keeps its body, and only it"
        );
    } else {
        assert_eq!(
            rule_facts(&branch, session, &shared).await?,
            Vec::<Fact>::new(),
            "no rule fact is left under the shared entity"
        );
    }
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

/// The reader of any layer under its own entity, where it belongs, and
/// beside it two bodies of the `channel:` reader: in the current format,
/// and as the `control:` reader in the format 4 the previous release
/// wrote it in (captured at 2667910a; relabelling a format 6 body as an
/// earlier format gives bytes no release reads), which the upgrade
/// renames, as a replica on the release before this one could hold
/// them. One `upgrade_rules` run withdraws both bodies of the
/// `channel:` reader from the entity and stores it under its identity,
/// so the entity holds the reader of any layer alone and it fires; a
/// second run finds nothing.
async fn two_bodies_beside_a_kept_rule_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let channel = toggle(Some("channel:"))?;
    let any = toggle(None)?;
    let shared = any.this();
    let control = toggle(Some("control:"))?;
    let earlier = super::rule_writes_migration_tests::control_toggle_before();
    assert_eq!(format_of(&earlier), Some(4), "the earlier body is format 4");
    assert_ne!(earlier, channel.encode(), "two bodies of one rule");
    assert_eq!(
        InductiveRule::decode(&earlier)
            .map_err(anyhow::Error::msg)?
            .this(),
        control.this(),
        "the earlier body decodes to the control: reader"
    );

    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    install(&branch, session, &[&any]).await?;
    let mut changes = Changes::new();
    for body in [channel.encode(), earlier] {
        AttributeStatement {
            the: Relation::from(source_attr()),
            of: shared.clone(),
            is: Value::Bytes(body),
            cardinality: Some(Cardinality::Many),
        }
        .assert(&mut changes);
    }
    arrive(&branch, session, changes).await?;
    branch.refresh(session).await?;
    assert_eq!(sources(&repo, session, &shared).await?.len(), 3);

    let upgraded = branch.upgrade_rules().perform(session).await?;
    assert_eq!(
        upgraded.reinstalled,
        vec![(shared.clone(), channel.this())],
        "{upgraded:?}"
    );
    assert_eq!(
        sources(&repo, session, &shared).await?,
        vec![Value::Bytes(any.encode())],
        "the reader of any layer keeps its body, and only it"
    );
    assert_eq!(
        sources(&repo, session, &channel.this()).await?,
        vec![Value::Bytes(channel.encode())],
        "the channel: reader under its identity, in the current format"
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
async fn it_moves_every_body_of_a_rule_from_beside_one_that_stays_on_a_volatile_branch()
-> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    two_bodies_beside_a_kept_rule_scenario(&session, &peer).await
}

/// Native only, as below; the web run of
/// `it_moves_every_body_of_a_rule_from_beside_one_that_stays_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_moves_every_body_of_a_rule_from_beside_one_that_stays_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    two_bodies_beside_a_kept_rule_scenario(&session, &peer).await
}

/// A rule reading `ping` and `pong` of one thing in one layer, whichever
/// it is: the two slots are bound to `?layer`, which nothing else reads.
fn pinged_in_one_layer() -> Result<DeductiveRule> {
    let rule: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
        "deduce": { "with": {
            "seen": { "the": "log/seen", "as": "entity:" },
            "heard": { "the": "log/heard", "as": "entity:" }
        } },
        "when": [{
            "assert": { "with": {
                "ping": { "the": "cmd/ping", "as": "entity:", "in": { "?": { "name": "a" } } },
                "pong": { "the": "cmd/pong", "as": "entity:", "in": { "?": { "name": "b" } } }
            } },
            "where": {
                "this": { "?": { "name": "this" } },
                "ping": { "?": { "name": "seen" } },
                "pong": { "?": { "name": "heard" } },
                "a": { "?": { "name": "layer" } },
                "b": { "?": { "name": "layer" } }
            }
        }]
    }))?;
    Ok(rule.compile()?)
}

/// The claim that `of` has `the` as `is`, written into the primary
/// unless placed in a layer.
fn ping(the: &str, of: &Entity, is: &Entity) -> AttributeStatement {
    AttributeStatement {
        the: relation(the),
        of: of.clone(),
        is: Value::Entity(is.clone()),
        cardinality: Some(Cardinality::One),
    }
}

/// The things `rule`, laid over a read of `stack`, derives, in order.
async fn derived<S: PeerSpace>(
    stack: &crate::Stack,
    session: &Peer<S, Session>,
    rule: &DeductiveRule,
) -> Result<Vec<Entity>> {
    let mut terms = Parameters::new();
    for name in ["this", "seen", "heard"] {
        terms.insert(name.into(), Term::var(name));
    }
    let rows = stack
        .query()
        .with(rule)
        .select(ConceptQuery {
            predicate: rule.conclusion().clone(),
            terms,
        })
        .perform(session)
        .try_vec()
        .await?;
    let mut things: Vec<Entity> = rows.iter().map(|row| row.entity().clone()).collect();
    things.sort();
    things.dedup();
    Ok(things)
}

/// A rule whose two layer slots are bound to one variable nothing else
/// reads pairs a `ping` and a `pong` held in one layer, and not one held
/// in the primary with one held in `session:`. The premises the compiled
/// rule runs, laid over the stack as a rule of their own, derive what
/// the rule read back from its body derives: nothing runs that is not
/// stored.
async fn one_layer_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let stack = branch.stack().perform(session).await?;
    let own = crate::session_layer();
    let apart = Entity::new()?;
    let together = Entity::new()?;
    let primary = Entity::new()?;
    let signal = Entity::new()?;
    stack
        .transaction()
        .assert(ping("cmd/ping", &apart, &signal).at(own.clone()))
        .assert(ping("cmd/pong", &apart, &signal))
        .assert(ping("cmd/ping", &together, &signal).at(own.clone()))
        .assert(ping("cmd/pong", &together, &signal).at(own.clone()))
        .assert(ping("cmd/ping", &primary, &signal))
        .assert(ping("cmd/pong", &primary, &signal))
        .commit()
        .publish()
        .perform(session)
        .await?;

    let rule = pinged_in_one_layer()?;
    let running = DeductiveRule::new(
        rule.conclusion().clone(),
        rule.analysis().premises().cloned().collect(),
    )?;
    let stored = DeductiveRule::decode(&rule.encode()).map_err(anyhow::Error::msg)?;
    let mut expected = vec![together, primary];
    expected.sort();
    assert_eq!(
        derived(&stack, session, &stored).await?,
        expected,
        "the stored rule pairs fields held in one layer"
    );
    assert_eq!(
        derived(&stack, session, &running).await?,
        expected,
        "the rule as compiled runs the stored rule: no pair across two layers"
    );
    assert_eq!(derived(&stack, session, &rule).await?, expected);
    Ok(())
}

/// How [`pinged_by_stamp`] reads the stamp.
#[derive(Clone, Copy, Debug)]
enum Stamp {
    /// Its value a blank, in the slot named like it.
    Blank,
    /// Its value `?w`, the mark's value, in the slot named like it.
    Marked,
    /// Its value `?w`, the mark's value, in a slot bound to `?w`.
    Joined,
}

/// A rule concluding what `this` pings and marks, given (or, when
/// `negated`, unless) `this` holds a stamp read as `stamp` says. A slot
/// named like the stamp is one the premise leaves unbound, whatever it
/// binds the stamp to, as `main` runs it: the stamp is read in any layer.
/// A slot bound to the stamp's variable reads it in the layer its value
/// names.
fn pinged_by_stamp(negated: bool, stamp: Stamp) -> Result<DeductiveRule> {
    let var = |name: &str| serde_json::json!({ "?": { "name": name } });
    let mut when = vec![
        serde_json::json!({
            "assert": { "with": { "ping": { "the": "cmd/ping", "as": "entity:" } } },
            "where": { "this": var("this"), "ping": var("seen") }
        }),
        serde_json::json!({
            "assert": { "with": { "mark": { "the": "cmd/mark", "as": "entity:" } } },
            "where": { "this": var("this"), "mark": var("w") }
        }),
    ];
    let (slot, value) = match stamp {
        Stamp::Blank => ("stamp", serde_json::json!({ "?": {} })),
        Stamp::Marked => ("stamp", var("w")),
        Stamp::Joined => ("at", var("w")),
    };
    let mut bound = serde_json::json!({ "this": var("this"), "stamp": value });
    if let Stamp::Joined = stamp {
        bound["at"] = var("w");
    }
    let stamp = serde_json::json!({
        "assert": { "with": {
            "stamp": { "the": "cmd/stamp", "as": "entity:", "in": var(slot) }
        } },
        "where": bound
    });
    let mut unless = Vec::new();
    if negated {
        unless.push(stamp);
    } else {
        when.push(stamp);
    }
    let rule: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
        "deduce": { "with": { "seen": { "the": "log/seen", "as": "entity:" } } },
        "when": when,
        "unless": unless
    }))?;
    Ok(rule.compile()?)
}

/// The things the rules installed on the branch under `stack` conclude
/// `log/seen` of, in order.
async fn seen<S: PeerSpace>(
    stack: &crate::Stack,
    session: &Peer<S, Session>,
    rule: &DeductiveRule,
) -> Result<Vec<Entity>> {
    let mut terms = Parameters::new();
    for name in ["this", "seen"] {
        terms.insert(name.into(), Term::var(name));
    }
    let rows = stack
        .query()
        .select(ConceptQuery {
            predicate: rule.conclusion().clone(),
            terms,
        })
        .perform(session)
        .try_vec()
        .await?;
    let mut things: Vec<Entity> = rows.iter().map(|row| row.entity().clone()).collect();
    things.sort();
    things.dedup();
    Ok(things)
}

/// [`pinged_by_stamp`], each way, is stored in a body that decodes to it,
/// and the commit installing it lands: the branch holds its body under its
/// identity. Of three things that ping and mark the session layer, one
/// holds no stamp, one a stamp naming the session layer held there, and
/// one the same stamp held in the primary. Read in the slot named like
/// it, with a blank or the mark's value, the stamp is read in any layer:
/// given, the two stamped things are concluded; under `unless`, only the
/// unstamped one, the negation binding nothing. Read in a slot bound to
/// the mark's value, the stamp must be held in the layer it names: given,
/// only the thing holding it there; under `unless`, the other two.
async fn stamp_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    negated: bool,
    stamp: Stamp,
) -> Result<()> {
    let rule = pinged_by_stamp(negated, stamp)?;
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    branch
        .transaction()
        .assert(&rule)
        .commit()
        .publish()
        .perform(session)
        .await?;
    let held = sources(&repo, session, &rule.this()).await?;
    assert_eq!(held, vec![Value::Bytes(rule.encode())], "installed");
    let Some(Value::Bytes(body)) = held.first() else {
        panic!("a body: {held:?}");
    };
    assert_eq!(
        DeductiveRule::decode(body)
            .map_err(anyhow::Error::msg)?
            .this(),
        rule.this(),
        "the body the branch holds is the rule"
    );

    let stack = branch.stack().perform(session).await?;
    let own = crate::session_layer();
    let signal = Entity::new()?;
    let unstamped = Entity::new()?;
    let stamped = Entity::new()?;
    let elsewhere = Entity::new()?;
    let mut transaction = stack.transaction();
    for thing in [&unstamped, &stamped, &elsewhere] {
        transaction = transaction
            .assert(ping("cmd/ping", thing, &signal))
            .assert(ping("cmd/mark", thing, &own));
    }
    transaction
        .assert(ping("cmd/stamp", &stamped, &own).at(own.clone()))
        .assert(ping("cmd/stamp", &elsewhere, &own))
        .commit()
        .publish()
        .perform(session)
        .await?;
    let mut expected = match (negated, stamp) {
        (false, Stamp::Blank | Stamp::Marked) => vec![stamped, elsewhere],
        (true, Stamp::Blank | Stamp::Marked) => vec![unstamped],
        (false, Stamp::Joined) => vec![stamped],
        (true, Stamp::Joined) => vec![unstamped, elsewhere],
    };
    expected.sort();
    assert_eq!(
        seen(&stack, session, &rule).await?,
        expected,
        "unless {negated}, {stamp:?}"
    );
    Ok(())
}

/// A rule concluding what `this` pings, reading `ping` in the slot `a` and
/// an optional `pong` it binds nothing to in the slot `b`, both slots
/// bound to `?layer`, which nothing else reads.
fn pinged_beside_an_optional_pong() -> Result<DeductiveRule> {
    let rule: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
        "deduce": { "with": { "seen": { "the": "log/seen", "as": "entity:" } } },
        "when": [{
            "assert": { "with": {
                "ping": { "the": "cmd/ping", "as": "entity:", "in": { "?": { "name": "a" } } },
                "pong": {
                    "the": "cmd/pong", "as": "entity:", "in": { "?": { "name": "b" } },
                    "optional": true
                }
            } },
            "where": {
                "this": { "?": { "name": "this" } },
                "ping": { "?": { "name": "seen" } },
                "a": { "?": { "name": "layer" } },
                "b": { "?": { "name": "layer" } }
            }
        }]
    }))?;
    Ok(rule.compile()?)
}

/// The optional `pong` reads nothing, so the rule reads it not at all,
/// nor the slot only it reads in: the body it stores binds no slot `b`,
/// and decodes. The commit installing it lands, the branch loaded afresh
/// holds its body under its identity, and it concludes what a thing
/// pings, in whichever layer.
async fn optional_pong_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let rule = pinged_beside_an_optional_pong()?;
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    branch
        .transaction()
        .assert(&rule)
        .commit()
        .publish()
        .perform(session)
        .await?;
    let held = sources(&repo, session, &rule.this()).await?;
    assert_eq!(held, vec![Value::Bytes(rule.encode())], "installed");
    let Some(Value::Bytes(body)) = held.first() else {
        panic!("a body: {held:?}");
    };
    assert_eq!(
        DeductiveRule::decode(body)
            .map_err(anyhow::Error::msg)?
            .this(),
        rule.this(),
        "the body the branch holds is the rule"
    );

    let stack = branch.stack().perform(session).await?;
    let own = crate::session_layer();
    let signal = Entity::new()?;
    let (primary, layered) = (Entity::new()?, Entity::new()?);
    stack
        .transaction()
        .assert(ping("cmd/ping", &primary, &signal))
        .assert(ping("cmd/ping", &layered, &signal).at(own.clone()))
        .commit()
        .publish()
        .perform(session)
        .await?;
    let mut expected = vec![primary, layered];
    expected.sort();
    assert_eq!(seen(&stack, session, &rule).await?, expected);
    Ok(())
}

/// A rule concluding what `this` pings, from a premise reading `ping` and
/// an optional `pong` it binds to `?z`, written twice; with `layered`,
/// each field reads in the slot named like it. Once the repeat is read as
/// the premise once, `?z` is read once, a blank, and the optional `pong`
/// reads nothing.
fn pinged_twice_beside_an_optional_pong(layered: bool) -> Result<DeductiveRule> {
    let var = |name: &str| serde_json::json!({ "?": { "name": name } });
    let mut ping = serde_json::json!({ "the": "cmd/ping", "as": "entity:" });
    let mut pong = serde_json::json!({ "the": "cmd/pong", "as": "entity:", "optional": true });
    if layered {
        ping["in"] = var("ping");
        pong["in"] = var("pong");
    }
    let premise = serde_json::json!({
        "assert": { "with": { "ping": ping, "pong": pong } },
        "where": { "this": var("this"), "ping": var("seen"), "pong": var("z") }
    });
    let rule: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
        "deduce": { "with": { "seen": { "the": "log/seen", "as": "entity:" } } },
        "when": [premise.clone(), premise]
    }))?;
    Ok(rule.compile()?)
}

/// [`pinged_twice_beside_an_optional_pong`], each way, is stored in a
/// body that decodes to it, the commit installing it lands, and it
/// concludes what a thing pings, with a `pong` or without.
async fn twice_optional_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    layered: bool,
) -> Result<()> {
    let rule = pinged_twice_beside_an_optional_pong(layered)?;
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    branch
        .transaction()
        .assert(&rule)
        .commit()
        .publish()
        .perform(session)
        .await?;
    let held = sources(&repo, session, &rule.this()).await?;
    assert_eq!(held, vec![Value::Bytes(rule.encode())], "installed");
    let Some(Value::Bytes(body)) = held.first() else {
        panic!("a body: {held:?}");
    };
    assert_eq!(
        DeductiveRule::decode(body)
            .map_err(anyhow::Error::msg)?
            .this(),
        rule.this(),
        "the body the branch holds is the rule"
    );

    let stack = branch.stack().perform(session).await?;
    let signal = Entity::new()?;
    let (alone, answered) = (Entity::new()?, Entity::new()?);
    stack
        .transaction()
        .assert(ping("cmd/ping", &alone, &signal))
        .assert(ping("cmd/ping", &answered, &signal))
        .assert(ping("cmd/pong", &answered, &signal))
        .commit()
        .publish()
        .perform(session)
        .await?;
    let mut expected = vec![alone, answered];
    expected.sort();
    assert_eq!(
        seen(&stack, session, &rule).await?,
        expected,
        "layered {layered}"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_installs_and_fires_a_premise_written_twice_beside_an_optional_field_on_a_volatile_branch()
-> Result<()> {
    for layered in [false, true] {
        let (session, peer) = test_session_with_peer().await;
        twice_optional_scenario(&session, &peer, layered).await?;
    }
    Ok(())
}

/// Native only, as below; the web run of
/// `it_installs_and_fires_a_premise_written_twice_beside_an_optional_field_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_installs_and_fires_a_premise_written_twice_beside_an_optional_field_on_a_filesystem_branch()
-> Result<()> {
    for layered in [false, true] {
        let root = tempfile::tempdir()?;
        let (session, peer) = filesystem_session_with_peer(root.path()).await?;
        twice_optional_scenario(&session, &peer, layered).await?;
    }
    Ok(())
}

/// A rule concluding what `this` pings, given it holds a stamp read in
/// the slot `this` (`in: ?this`), as `main` reads it: the premise binds
/// `this` to the thing, not to a layer, so the slot is one it leaves
/// unbound, and the stamp is read in any layer.
fn pinged_stamped_in_this() -> Result<DeductiveRule> {
    let var = |name: &str| serde_json::json!({ "?": { "name": name } });
    let rule: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
        "deduce": { "with": { "seen": { "the": "log/seen", "as": "entity:" } } },
        "when": [
            {
                "assert": { "with": { "ping": { "the": "cmd/ping", "as": "entity:" } } },
                "where": { "this": var("this"), "ping": var("seen") }
            },
            {
                "assert": { "with": {
                    "stamp": { "the": "cmd/stamp", "as": "entity:", "in": var("this") }
                } },
                "where": { "this": var("this"), "stamp": var("w") }
            }
        ]
    }))?;
    Ok(rule.compile()?)
}

/// [`pinged_stamped_in_this`] installs, and concludes a thing stamped in
/// the primary and one stamped in the session layer, and not one holding
/// no stamp.
async fn stamped_in_this_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let rule = pinged_stamped_in_this()?;
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    branch
        .transaction()
        .assert(&rule)
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert_eq!(
        sources(&repo, session, &rule.this()).await?,
        vec![Value::Bytes(rule.encode())],
        "installed"
    );
    let stack = branch.stack().perform(session).await?;
    let own = crate::session_layer();
    let signal = Entity::new()?;
    let (unstamped, primary, layered) = (Entity::new()?, Entity::new()?, Entity::new()?);
    let mut transaction = stack.transaction();
    for thing in [&unstamped, &primary, &layered] {
        transaction = transaction.assert(ping("cmd/ping", thing, &signal));
    }
    transaction
        .assert(ping("cmd/stamp", &primary, &signal))
        .assert(ping("cmd/stamp", &layered, &signal).at(own.clone()))
        .commit()
        .publish()
        .perform(session)
        .await?;
    let mut expected = vec![primary, layered];
    expected.sort();
    assert_eq!(seen(&stack, session, &rule).await?, expected);
    Ok(())
}

#[dialog_common::test]
async fn it_reads_a_field_in_the_slot_this_in_any_layer_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    stamped_in_this_scenario(&session, &peer).await
}

/// Native only, as below; the web run of
/// `it_reads_a_field_in_the_slot_this_in_any_layer_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_a_field_in_the_slot_this_in_any_layer_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    stamped_in_this_scenario(&session, &peer).await
}

/// The layer [`hinted`] names in its head.
#[derive(Clone, Copy, Debug)]
enum Hint {
    /// `?w`, bound by a premise of its own.
    Bound,
    /// The head's own value (`hint in: ?hint`).
    Itself,
}

/// A rule concluding `log/hint` of what `this` hints, its head in a
/// variable layer the body binds, as `hint` says.
fn hinted(hint: Hint) -> Result<DeductiveRule> {
    let var = |name: &str| serde_json::json!({ "?": { "name": name } });
    let layer = match hint {
        Hint::Bound => var("w"),
        Hint::Itself => var("hint"),
    };
    let rule: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
        "deduce": { "with": { "hint": { "the": "log/hint", "as": "entity:", "in": layer } } },
        "when": [
            {
                "assert": { "with": { "hint": { "the": "cmd/hint", "as": "entity:" } } },
                "where": { "this": var("this"), "hint": var("hint") }
            },
            {
                "assert": { "with": { "mark": { "the": "cmd/mark", "as": "entity:" } } },
                "where": { "this": var("this"), "mark": var("w") }
            }
        ]
    }))?;
    Ok(rule.compile()?)
}

/// The things whose `log/hint` is read in `layer`, or in any layer with
/// none, from the rules installed on `stack`'s branch, and `rule` too when
/// `laid` is given.
async fn hinted_in<S: PeerSpace>(
    stack: &crate::Stack,
    session: &Peer<S, Session>,
    layer: Option<&Entity>,
    laid: Option<&DeductiveRule>,
) -> Result<Vec<Entity>> {
    let mut field = serde_json::json!({ "the": "log/hint", "as": "entity:" });
    if let Some(layer) = layer {
        field["in"] = layer.to_string().into();
    }
    let predicate: ConceptDescriptor =
        serde_json::from_value(serde_json::json!({ "with": { "hint": field } }))?;
    let mut terms = Parameters::new();
    for name in ["this", "hint"] {
        terms.insert(name.into(), Term::var(name));
    }
    let query = stack.query();
    let query = match laid {
        Some(rule) => query.with(rule),
        None => query,
    };
    let rows = query
        .select(ConceptQuery { predicate, terms })
        .perform(session)
        .try_vec()
        .await?;
    let mut things: Vec<Entity> = rows.iter().map(|row| row.entity().clone()).collect();
    things.sort();
    things.dedup();
    Ok(things)
}

/// [`hinted`], each way, compiles and is no rule here: a deduced fact is
/// in no layer (the maintainer's decision of 2026-12-14), so a head in a
/// layer its body binds says where a deduction's conclusion goes, which
/// no deduction may. Laid over a read by its caller it fails the read,
/// `EvaluationError::RefusedRule` (`placed`); its commit is refused,
/// `CommitError::InvalidRule` with `RuleError::Placed`, and nothing is
/// written: no body is stored and nothing is derived. An inductive head
/// writes into the layer its body binds (`retract_assert_tests`).
async fn hinted_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    hint: Hint,
) -> Result<()> {
    let rule = hinted(hint)?;
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let (own, channel) = (crate::session_layer(), crate::channel_layer());
    let (here, there) = (Entity::new()?, Entity::new()?);
    let signal = Entity::new()?;
    let named = |layer: &Entity| match hint {
        Hint::Bound => (signal.clone(), layer.clone()),
        Hint::Itself => (layer.clone(), signal.clone()),
    };
    let mut transaction = branch.transaction();
    for (thing, layer) in [(&here, &own), (&there, &channel)] {
        let (hinted, marked) = named(layer);
        transaction = transaction
            .assert(ping("cmd/hint", thing, &hinted))
            .assert(ping("cmd/mark", thing, &marked));
    }
    transaction.commit().publish().perform(session).await?;
    let layer = match hint {
        Hint::Bound => "?w",
        Hint::Itself => "?hint",
    };

    let stack = branch.stack().perform(session).await?;
    let laid = hinted_in(&stack, session, None, Some(&rule)).await;
    let refused = laid
        .as_ref()
        .map_err(|error| error.downcast_ref::<EvaluationError>());
    assert!(
        matches!(
            &refused,
            Err(Some(EvaluationError::RefusedRule { rule: refused, reason }))
                if *refused == rule.this().to_string() && reason.starts_with("placed:")
        ),
        "{hint:?} laid over: {laid:?}"
    );

    let before = branch.revision();
    let committed = branch
        .transaction()
        .assert(&rule)
        .commit()
        .publish()
        .perform(session)
        .await;
    assert!(
        matches!(
            &committed,
            Err(crate::CommitError::InvalidRule {
                reason: crate::RuleError::Placed { layer: said },
                ..
            }) if said.starts_with('?')
        ),
        "{hint:?} ({layer}) committed: {committed:?}"
    );
    assert_eq!(branch.revision(), before, "{hint:?}: nothing is written");
    assert!(
        sources(&repo, session, &rule.this()).await?.is_empty(),
        "{hint:?}: no body is stored"
    );
    let stack = branch.stack().perform(session).await?;
    assert_eq!(
        hinted_in(&stack, session, None, None).await?,
        Vec::<Entity>::new(),
        "{hint:?}: nothing derived"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_refuses_a_head_in_a_layer_its_body_binds_on_a_volatile_branch() -> Result<()> {
    for hint in [Hint::Bound, Hint::Itself] {
        let (session, peer) = test_session_with_peer().await;
        hinted_scenario(&session, &peer, hint).await?;
    }
    Ok(())
}

/// Native only, as below; the web run of
/// `it_refuses_a_head_in_a_layer_its_body_binds_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_refuses_a_head_in_a_layer_its_body_binds_on_a_filesystem_branch() -> Result<()> {
    for hint in [Hint::Bound, Hint::Itself] {
        let root = tempfile::tempdir()?;
        let (session, peer) = filesystem_session_with_peer(root.path()).await?;
        hinted_scenario(&session, &peer, hint).await?;
    }
    Ok(())
}

/// A rule concluding `x` and `u`, two fields of `log/x`, from `p/c` and
/// `p/b` of `this`, each field read in the layer `layers` gives it, in
/// any layer with none, and its head fields named `names`.
fn twice_headed(layers: [Option<&str>; 2], names: [&str; 2]) -> Result<DeductiveRuleDescriptor> {
    let var = |name: &str| serde_json::json!({ "?": { "name": name } });
    let field = |layer: Option<&str>| {
        let mut field = serde_json::json!({ "the": "log/x", "as": "entity:" });
        if let Some(layer) = layer {
            field["in"] = layer.into();
        }
        field
    };
    let [x, u] = names;
    let rule: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
        "deduce": { "with": { x: field(layers[0]), u: field(layers[1]) } },
        "when": [{
            "assert": { "with": {
                "a": { "the": "p/c", "as": "entity:" },
                "b": { "the": "p/b", "as": "entity:" }
            } },
            "where": { "this": var("this"), "a": var(x), "b": var(u) }
        }]
    }))?;
    Ok(rule)
}

/// What a read of `rule`'s conclusion answers on `stack`, laid over it.
async fn concluded<S: PeerSpace>(
    stack: &crate::Stack,
    session: &Peer<S, Session>,
    rule: &DeductiveRule,
) -> Result<usize, EvaluationError> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    for (name, _) in rule.conclusion().with().iter() {
        terms.insert(name.into(), Term::var(name));
    }
    stack
        .query()
        .with(rule)
        .select(ConceptQuery {
            predicate: rule.conclusion().clone(),
            terms,
        })
        .perform(session)
        .try_vec()
        .await
        .map(|rows| rows.len())
}

/// A head of two fields of one attribute derives both from one of them,
/// which leaves the other unbound: the read of its conclusion is refused,
/// as `main` refuses it, in every spelling, a field read in a layer or
/// none, and from the body it is stored in. Read as one field, the two
/// would come back equal, which is no row the rule derives.
///
/// A field concluded into a layer makes the rule no rule here (a deduced
/// fact is in no layer, the maintainer's decision of 2026-12-14): laid
/// over the query by its caller it is refused,
/// `EvaluationError::RefusedRule`, `channel-conclusion` for a channel and
/// `placed` for any other layer, before the read is asked.
///
/// Two fields in one layer, or both in none, write one cell of a relation
/// of cardinality one with two values, and a head of writes refuses that
/// as it compiles (`TypeError::ConflictingWrites`), so there is no body of
/// it to read; one `main` stored, in the format before writes, reads back
/// refused (`BodyError::IllTyped`), and nothing derives from it.
async fn twice_headed_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let (this, c, b) = (Entity::new()?, Entity::new()?, Entity::new()?);
    branch
        .transaction()
        .assert(ping("p/c", &this, &c))
        .assert(ping("p/b", &this, &b))
        .commit()
        .publish()
        .perform(session)
        .await?;
    let stack = branch.stack().perform(session).await?;
    for layers in [
        [None, None],
        [Some("session:"), None],
        [None, Some("session:")],
        [Some("session:"), Some("session:")],
        [Some("channel:"), None],
    ] {
        for names in [["x", "u"], ["q", "a"]] {
            let descriptor = twice_headed(layers, names)?;
            if layers[0] == layers[1] {
                let refused = descriptor.clone().compile();
                assert!(
                    matches!(
                        &refused,
                        Err(TypeError::ConflictingWrites { the, .. }) if the == "log/x"
                    ),
                    "{layers:?} {names:?}: {refused:?}"
                );
                /// A body `main` stored: the descriptor beside its format.
                #[derive(serde::Serialize)]
                struct Envelope<T> {
                    format: u64,
                    rule: T,
                }
                let earlier = serde_ipld_dagcbor::to_vec(&Envelope {
                    format: PATTERN_FORMAT,
                    rule: &descriptor,
                })?;
                let read = DeductiveRule::read(&earlier);
                assert!(
                    matches!(&read, Err(BodyError::IllTyped(_))),
                    "{layers:?} {names:?} stored: {read:?}"
                );
                continue;
            }
            let rule = descriptor.compile()?;
            let stored = DeductiveRule::decode(&rule.encode()).map_err(anyhow::Error::msg)?;
            for (read, rule) in [("written", &rule), ("stored", &stored)] {
                let refused = concluded(&stack, session, rule).await;
                // A field concluded into a channel makes the rule no rule
                // here, a deduced fact being in no layer: laid over the
                // query by its caller, it is refused, where a peer's is
                // set aside.
                if layers.contains(&Some("channel:")) {
                    assert!(
                        matches!(
                            &refused,
                            Err(EvaluationError::RefusedRule { rule: refused, reason })
                                if *refused == rule.this().to_string()
                                    && reason == "channel-conclusion: the rule concludes a fact in channel:, a channel"
                        ),
                        "{layers:?} {names:?} {read}: {refused:?}"
                    );
                    continue;
                }
                if layers.iter().any(Option::is_some) {
                    assert!(
                        matches!(
                            &refused,
                            Err(EvaluationError::RefusedRule { rule: refused, reason })
                                if *refused == rule.this().to_string()
                                    && reason == "placed: the rule concludes a fact in session:, and a deduced fact is in no layer"
                        ),
                        "{layers:?} {names:?} {read}: {refused:?}"
                    );
                    continue;
                }
                assert!(
                    matches!(
                        &refused,
                        Err(EvaluationError::Store(reason))
                            if reason.starts_with("covering rule:")
                                && reason.contains("does not bind variable")
                    ),
                    "{layers:?} {names:?} {read}: {refused:?}"
                );
            }
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_refuses_a_head_of_two_fields_of_one_attribute_as_main_does_on_a_volatile_branch()
-> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    twice_headed_scenario(&session, &peer).await
}

/// Native only, as below; the web run of
/// `it_refuses_a_head_of_two_fields_of_one_attribute_as_main_does_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_refuses_a_head_of_two_fields_of_one_attribute_as_main_does_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    twice_headed_scenario(&session, &peer).await
}

#[dialog_common::test]
async fn it_installs_and_fires_a_rule_dropping_an_optional_field_from_a_shared_slot_on_a_volatile_branch()
-> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    optional_pong_scenario(&session, &peer).await
}

/// Native only, as below; the web run of
/// `it_installs_and_fires_a_rule_dropping_an_optional_field_from_a_shared_slot_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_installs_and_fires_a_rule_dropping_an_optional_field_from_a_shared_slot_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    optional_pong_scenario(&session, &peer).await
}

#[dialog_common::test]
async fn it_installs_and_fires_a_rule_reading_a_field_in_the_slot_named_like_it_on_a_volatile_branch()
-> Result<()> {
    for negated in [false, true] {
        for stamp in [Stamp::Blank, Stamp::Marked, Stamp::Joined] {
            let (session, peer) = test_session_with_peer().await;
            stamp_scenario(&session, &peer, negated, stamp).await?;
        }
    }
    Ok(())
}

/// Native only, as below; the web run of
/// `it_installs_and_fires_a_rule_reading_a_field_in_the_slot_named_like_it_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_installs_and_fires_a_rule_reading_a_field_in_the_slot_named_like_it_on_a_filesystem_branch()
-> Result<()> {
    for negated in [false, true] {
        for stamp in [Stamp::Blank, Stamp::Marked, Stamp::Joined] {
            let root = tempfile::tempdir()?;
            let (session, peer) = filesystem_session_with_peer(root.path()).await?;
            stamp_scenario(&session, &peer, negated, stamp).await?;
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_runs_slots_sharing_a_variable_read_once_in_one_layer_on_a_volatile_branch() -> Result<()>
{
    let (session, peer) = test_session_with_peer().await;
    one_layer_scenario(&session, &peer).await
}

/// Native only, as below; the web run of
/// `it_runs_slots_sharing_a_variable_read_once_in_one_layer_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_runs_slots_sharing_a_variable_read_once_in_one_layer_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    one_layer_scenario(&session, &peer).await
}

#[dialog_common::test]
async fn it_stores_each_layer_a_rule_reads_as_its_own_rule_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    three_spellings_scenario(&session, &peer).await
}

#[dialog_common::test]
async fn it_fires_a_channel_reader_beside_a_memory_reader_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    two_readers_scenario(&session, &peer).await
}

#[dialog_common::test]
async fn it_splits_readers_of_two_layers_stored_under_one_entity_on_a_volatile_branch() -> Result<()>
{
    let (session, peer) = test_session_with_peer().await;
    upgraded_scenario(&session, &peer, false).await
}

#[dialog_common::test]
async fn it_keeps_the_reader_of_any_layer_where_readers_of_two_layers_moved_from_on_a_volatile_branch()
-> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    upgraded_scenario(&session, &peer, true).await
}

/// Native only: the filesystem provider is the native one. In the browser
/// a branch is kept in IndexedDB and OPFS, and the web run of
/// `it_stores_each_layer_a_rule_reads_as_its_own_rule_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_stores_each_layer_a_rule_reads_as_its_own_rule_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    three_spellings_scenario(&session, &peer).await
}

/// Native only, as above; the web run of
/// `it_fires_a_channel_reader_beside_a_memory_reader_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_fires_a_channel_reader_beside_a_memory_reader_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    two_readers_scenario(&session, &peer).await
}

/// Native only, as above; the web run of
/// `it_splits_readers_of_two_layers_stored_under_one_entity_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_splits_readers_of_two_layers_stored_under_one_entity_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    upgraded_scenario(&session, &peer, false).await
}

/// Native only, as above; the web run of
/// `it_keeps_the_reader_of_any_layer_where_readers_of_two_layers_moved_from_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_keeps_the_reader_of_any_layer_where_readers_of_two_layers_moved_from_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    upgraded_scenario(&session, &peer, true).await
}
