//! A rule that names no layer but reads two fields of one attribute in
//! one premise moves to a new entity. The release before this one gave
//! such a rule an identity that depended on how its fields were named;
//! this one reads them by what they bind. A replica on that release
//! holds the rule under the entity it gave it, where this release does
//! not look, until `Branch::migrate` stores it under its own.
//! Run on the volatile and the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context as _, Result};
use dialog_corpus::tree::is_rule_storage;
use dialog_corpus::{Changes, Entity, Fact, Relation as CorpusRelation, Selector, Value};
use dialog_corpus::{Statement as _, Update as _, selector::Constrained};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::concept::query::ConceptQuery;
use dialog_query::query::Output as _;
use dialog_query::rule::statement::RuleFact;
use dialog_query::rule::{DeductiveRuleDescriptor, InductiveRuleDescriptor};
use dialog_query::{
    AttributeStatement, Cardinality, DeductiveRule, InductiveRule, Parameters, Relation, Term,
};
use futures_util::TryStreamExt as _;

use super::second_body_tests::errors;
use crate::QueryLayer;
#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};
use crate::rules::source_attr;
use crate::{Branch, CommitError, Repository, RuleError, Stack, session_layer};

mod settled_places;
mod withdrawal_oracle;

/// The entity `main` at `11a13275` stored the rule under.
const ENTITY_BEFORE: &str = "rule:8o28babUbUxfXrtPyusJ93JF35SXbJvtEaBAcWj18eBC";

/// The entity this release stores it under: its head hashed as the set
/// of writes it makes. (Spelled with its head as a concept, as #974
/// spelled it, it was `rule:5uba3rKQvxednDzW9aipRmU6HMy4SY9fPZjujgsfBYCj`;
/// its two alike variables numbered by trying each in the whole rule, as
/// before #2249, `rule:2HGEEs1nBSq5zRPdB4f4gpNVn9ibKuN57aaoHiKepz3T`.)
const ENTITY: &str = "deduce:1:ARjkEMNRE7wKz8TKcruue6FvNkSKqLVqb2YxV2Tp74hi";

/// The body `main` at `11a13275` stored.
const BODY_BEFORE: &str = "a26472756c65a2647768656e83a2657768657265a2622330a1613fa1646e616d65627e326474686973a1613fa1646e616d65627e3066617373657274a16477697468a1622330a262617367656e746974793a6374686563702f6ba2657768657265a2622330a1613fa1646e616d65627e326474686973a1613fa1646e616d65627e3166617373657274a16477697468a1622330a262617367656e746974793a6374686563702f6ba2657768657265a3622330a1613fa1646e616d65627e31622331a1613fa1646e616d65627e306474686973a1613fa1646e616d65647468697366617373657274a16477697468a2622330a262617367656e746974793a6374686563702f63622331a262617367656e746974793a6374686563702f6366646564756365a16477697468a1627e32a262617367656e746974793a63746865656c6f672f7866666f726d617404";

/// Sorts before the rule's identity.
const FIRST: &str = "rule:11111111111111111111111111111111";

/// Sorts after it.
const LAST: &str = "rule:zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz";

/// A fact a test writes: a rule's storage as the engine writes it
/// (`RuleFact`), which an application cannot (R39); any other as the
/// application's.
#[derive(Debug, Clone)]
pub(super) enum Written {
    Fact(AttributeStatement),
    Rule(RuleFact),
}

impl dialog_corpus::Statement for Written {
    fn assert(self, update: &mut impl dialog_corpus::Update) {
        match self {
            Written::Fact(fact) => fact.assert(update),
            Written::Rule(fact) => fact.assert(update),
        }
    }

    fn retract(self, update: &mut impl dialog_corpus::Update) {
        match self {
            Written::Fact(fact) => fact.retract(update),
            Written::Rule(fact) => fact.retract(update),
        }
    }
}

/// `the` of `of` as `is`, under cardinality many, as [`Written`] writes it.
pub(super) fn as_written(the: &str, of: &Entity, is: Value) -> Result<Written> {
    Ok(if is_rule_storage(the) {
        Written::Rule(RuleFact {
            the: the.parse()?,
            of: of.clone(),
            is,
        })
    } else {
        Written::Fact(AttributeStatement {
            the: relation(the)?,
            of: of.clone(),
            is,
            cardinality: Some(Cardinality::Many),
        })
    })
}

fn unhex(text: &str) -> Vec<u8> {
    (0..text.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&text[at..at + 2], 16).expect("hex"))
        .collect()
}

fn relation(the: &str) -> Result<Relation> {
    Ok(Relation::from(the.parse::<CorpusRelation>()?))
}

/// `this` names two things by `p/c`, each of which names `x` by `p/k`.
fn rule() -> Result<DeductiveRule> {
    rule_reading(None)
}

/// The rule, its field `a` read in `layer`, or in any layer with none.
fn rule_reading(layer: Option<&str>) -> Result<DeductiveRule> {
    let var = |name: &str| serde_json::json!({ "?": { "name": name } });
    let field = |the: &str| serde_json::json!({ "the": the, "as": "entity:" });
    let mut a = field("p/c");
    if let Some(layer) = layer {
        a["in"] = layer.into();
    }
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
        "deduce": { "with": { "x": { "the": "log/x", "as": "entity:" } } },
        "when": [
            {
                "assert": { "with": { "a": a, "b": field("p/c") } },
                "where": { "this": var("this"), "a": var("y"), "b": var("z") }
            },
            {
                "assert": { "with": { "k": field("p/k") } },
                "where": { "this": var("y"), "k": var("x") }
            },
            {
                "assert": { "with": { "k": field("p/k") } },
                "where": { "this": var("z"), "k": var("x") }
            }
        ]
    }))?;
    Ok(descriptor.compile()?)
}

/// The bodies stored under `rule`, from the branch loaded afresh.
async fn sources<S: PeerSpace>(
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

/// Every `dialog.rule/*` fact `branch` holds of `rule`, as its relation
/// and value, in one order.
async fn rule_facts<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    rule: &Entity,
) -> Result<Vec<(String, Value)>> {
    let facts: Vec<Fact> = branch
        .claims()
        .select(Selector::new().of(rule.clone()))
        .to_owned()
        .perform(session)
        .await?
        .try_collect()
        .await?;
    let mut facts: Vec<(String, Value)> = facts
        .into_iter()
        .filter(|fact| fact.the.as_str().starts_with("dialog.rule/"))
        .map(|fact| (fact.the.as_str().to_string(), fact.is))
        .collect();
    facts.sort_by_key(|fact| format!("{fact:?}"));
    Ok(facts)
}

/// The `dialog.rule/*` facts installing `rule` writes, read from a
/// branch of `repo` of its own.
async fn installed<S: PeerSpace>(
    repo: &Repository<dialog_credentials::Credential>,
    session: &Peer<S, Session>,
    rule: &DeductiveRule,
) -> Result<Vec<(String, Value)>> {
    let name = format!("installed-{}", rule.this().to_string().replace(':', "-"));
    let scratch = repo.branch(name.as_str()).open().perform(session).await?;
    scratch
        .transaction()
        .assert(rule)
        .commit()
        .publish()
        .perform(session)
        .await?;
    rule_facts(&scratch, session, &rule.this()).await
}

/// Lands on `branch`, under `entity`, every fact installing `rule`
/// writes, as a release that gave the rule `entity` stored it.
async fn stored_under<S: PeerSpace>(
    repo: &Repository<dialog_credentials::Credential>,
    branch: &Branch,
    session: &Peer<S, Session>,
    rule: &DeductiveRule,
    entity: &Entity,
) -> Result<()> {
    let mut changes = Changes::new();
    for (the, is) in installed(repo, session, rule).await? {
        // Such a release stored the body as bytes.
        let is = match the == source_attr().as_str() {
            true => Value::Bytes(rule.encode()),
            false => is,
        };
        AttributeStatement {
            the: relation(&the)?,
            of: entity.clone(),
            is,
            cardinality: Some(Cardinality::Many),
        }
        .assert(&mut changes);
    }
    arrive(branch, session, changes).await?;
    branch.refresh(session).await?;
    Ok(())
}

/// Commits a thing that names one thing by `p/c`, which names `x` by
/// `p/k`, and answers the thing and `x`.
async fn seed<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
) -> Result<(Entity, Entity)> {
    let (this, between, x) = (Entity::new()?, Entity::new()?, Entity::new()?);
    let claim = |the: &str, of: &Entity, is: &Entity| -> Result<AttributeStatement> {
        Ok(AttributeStatement {
            the: relation(the)?,
            of: of.clone(),
            is: Value::Entity(is.clone()),
            cardinality: Some(Cardinality::Many),
        })
    };
    branch
        .transaction()
        .assert(claim("p/c", &this, &between)?)
        .assert(claim("p/k", &between, &x)?)
        .commit()
        .publish()
        .perform(session)
        .await?;
    Ok((this, x))
}

/// What `x` the rule's conclusion holds for each thing, from the branch
/// loaded afresh.
async fn derived<S: PeerSpace>(
    repo: &Repository<dialog_credentials::Credential>,
    session: &Peer<S, Session>,
    rule: &DeductiveRule,
) -> Result<Vec<(Entity, Value)>> {
    let branch = repo.branch("main").load().perform(session).await?;
    derived_by(branch.query(), session, rule).await
}

/// [`derived`], of the layers `query` reads.
async fn derived_by<S: PeerSpace>(
    query: QueryLayer<'_>,
    session: &Peer<S, Session>,
    rule: &DeductiveRule,
) -> Result<Vec<(Entity, Value)>> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("x".into(), Term::var("x"));
    let rows = query
        .select(ConceptQuery {
            predicate: rule.conclusion().clone(),
            terms,
        })
        .perform(session)
        .try_vec()
        .await?;
    let mut rows: Vec<(Entity, Value)> = rows
        .iter()
        .filter_map(|row| Some((row.entity().clone(), row.source().value_of("x")?.clone())))
        .collect();
    rows.sort_by_key(|row| format!("{row:?}"));
    Ok(rows)
}

/// The rule as the release before stored it lands on a branch: under
/// the entity that release gave it, which is not its identity here, so
/// nothing is stored under its identity. `migrate` moves it there,
/// in this release's body, with every index installing it writes, and
/// leaves nothing under the entity it moved from; the rule fires, and a
/// second upgrade finds nothing.
async fn moved_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let rule = rule()?;
    let before: Entity = ENTITY_BEFORE.parse()?;
    assert_eq!(rule.this(), ENTITY.parse::<Entity>()?, "its identity here");
    assert_ne!(rule.this(), before, "not the one it had");
    let body = unhex(BODY_BEFORE);
    assert_eq!(
        DeductiveRule::decode(&body)
            .map_err(anyhow::Error::msg)?
            .this(),
        rule.this(),
        "the earlier body is the same rule"
    );

    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let mut changes = Changes::new();
    AttributeStatement {
        the: Relation::from(source_attr()),
        of: before.clone(),
        is: Value::Bytes(body.clone()),
        cardinality: Some(Cardinality::Many),
    }
    .assert(&mut changes);
    arrive(&branch, session, changes).await?;
    branch.refresh(session).await?;
    assert_eq!(
        sources(&repo, session, &before).await?,
        vec![Value::Bytes(body)]
    );
    assert!(
        sources(&repo, session, &rule.this()).await?.is_empty(),
        "nothing under its identity before the upgrade"
    );

    let upgraded = branch.migrate().perform(session).await?.rules;
    assert_eq!(
        upgraded.reinstalled,
        vec![(before.clone(), rule.this())],
        "{upgraded:?}"
    );
    assert_eq!(
        sources(&repo, session, &rule.this()).await?,
        vec![rule.stored()],
        "under its identity, in this release's body"
    );
    assert!(
        sources(&repo, session, &before).await?.is_empty(),
        "nothing left under the entity it moved from"
    );
    let loaded = repo.branch("main").load().perform(session).await?;
    assert_eq!(
        rule_facts(&loaded, session, &rule.this()).await?,
        installed(&repo, session, &rule).await?,
        "its body and every index under its identity"
    );
    assert!(
        rule_facts(&loaded, session, &before).await?.is_empty(),
        "no rule fact left under the entity it moved from"
    );
    let (this, x) = seed(&branch, session).await?;
    assert_eq!(
        derived(&repo, session, &rule).await?,
        vec![(this, Value::Entity(x))],
        "it fires"
    );

    let branch = repo.branch("main").load().perform(session).await?;
    let again = branch.migrate().perform(session).await?.rules;
    assert!(again.reinstalled.is_empty(), "{again:?}");
    assert!(again.rewritten.is_empty(), "{again:?}");
    Ok(())
}

/// `log/x(this) = x`, for the entry `a` of the dictionary `p.list` of
/// `this`, read by key: written and deduced alike, or the one `deduced`
/// says.
fn rule_reading_an_entry(deduced: Option<bool>) -> Result<DeductiveRule> {
    let var = |name: &str| serde_json::json!({ "?": { "name": name } });
    let mut read = serde_json::json!({
        "assert": {
            "the": { "domain": "p.list", "keyed": "dictionary" },
            "cardinality": "many",
        },
        "where": { "of": var("this"), "is": var("x"), "key": { "text:": "a" } },
    });
    if let Some(deduced) = deduced {
        read["where"]["deduced"] = deduced.into();
    }
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
        "deduce": { "with": { "x": { "the": "log/x", "as": "entity:" } } },
        "when": [read]
    }))?;
    Ok(descriptor.compile()?)
}

/// The rule entities `branch` reports under `dialog.rule/invalid`.
async fn invalid<S: PeerSpace>(branch: &Branch, session: &Peer<S, Session>) -> Result<Vec<Entity>> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("reason".into(), Term::var("reason"));
    let rows = branch
        .query()
        .select(ConceptQuery {
            predicate: serde_json::from_value(serde_json::json!({ "with": {
                "reason": { "the": "dialog.rule/invalid", "as": "text:" }
            }}))?,
            terms,
        })
        .perform(session)
        .try_vec()
        .await?;
    Ok(rows.iter().map(|row| row.entity().clone()).collect())
}

/// Builds of 0.6 left a constant `deduced` of a read by key, or of a
/// pattern, out of a rule's identity, so a rule reading written facts
/// alone was stored under the entity of the rule reading both. Such a
/// body, as a peer on one of them stored it, is set aside here, whether or
/// not the entity's own rule is stored beside it, and that rule answers.
/// `migrate` moves it to an entity of
/// its own, where it fires, and leaves the entity's own rule in place.
async fn deduced_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let both = rule_reading_an_entry(None)?;
    let written = rule_reading_an_entry(Some(false))?;
    let before = both.this();
    assert_ne!(written.this(), before, "a rule of its own");
    for beside in [false, true] {
        let repo = test_repo(session, peer).await;
        let branch = repo.branch("main").open().perform(session).await?;
        let (this, x) = (Entity::new()?, Entity::new()?);
        branch
            .transaction()
            .assert(AttributeStatement {
                the: relation("p.list/a")?,
                of: this.clone(),
                is: Value::Entity(x.clone()),
                cardinality: Some(Cardinality::Many),
            })
            .commit()
            .publish()
            .perform(session)
            .await?;
        if beside {
            let mut own = Changes::new();
            both.clone().assert(&mut own);
            arrive(&branch, session, own).await?;
            branch.refresh(session).await?;
        }
        stored_under(&repo, &branch, session, &written, &before).await?;

        let fires = vec![(this, Value::Entity(x))];
        let held = match beside {
            true => fires.clone(),
            false => Vec::new(),
        };
        assert_eq!(
            derived(&repo, session, &written).await?,
            held,
            "beside {beside}: only the entity's own rule fires before the upgrade"
        );
        // One body of an entity is judged for the report today, so one
        // beside the entity's own rule is not in it (#1525).
        if !beside {
            assert_eq!(
                invalid(&branch, session).await?,
                vec![before.clone()],
                "the body is reported"
            );
        }

        let upgraded = branch.migrate().perform(session).await?.rules;
        assert_eq!(
            upgraded.reinstalled,
            vec![(before.clone(), written.this())],
            "beside {beside}: {upgraded:?}"
        );
        assert_eq!(
            sources(&repo, session, &written.this()).await?,
            vec![written.stored()],
            "beside {beside}: under its own entity"
        );
        let stays = match beside {
            true => vec![both.stored()],
            false => Vec::new(),
        };
        assert_eq!(
            sources(&repo, session, &before).await?,
            stays,
            "beside {beside}: the entity keeps its own rule alone"
        );
        assert_eq!(
            derived(&repo, session, &written).await?,
            fires,
            "beside {beside}: it fires"
        );
        let branch = repo.branch("main").load().perform(session).await?;
        assert!(
            invalid(&branch, session).await?.is_empty(),
            "beside {beside}: nothing is set aside any more"
        );
        let again = branch.migrate().perform(session).await?.rules;
        assert!(again.reinstalled.is_empty(), "beside {beside}: {again:?}");
    }
    Ok(())
}

/// `log/x(this) = x`, for the target `x` of `this`, where the target has a
/// title, read in the layer `title` when it names one.
fn rule_checking_a_target(title: Option<&str>) -> Result<DeductiveRule> {
    let var = |name: &str| serde_json::json!({ "?": { "name": name } });
    let mut read = serde_json::json!({ "the": "doc/title", "as": "text:" });
    if let Some(layer) = title {
        read["in"] = layer.into();
    }
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
        "deduce": { "with": { "x": { "the": "log/x", "as": "entity:" } } },
        "when": [{
            "assert": { "with": { "target": {
                "the": "cmd.ping/target", "as": "entity:", "conforms": { "with": { "title": read } }
            } } },
            "where": { "this": var("this"), "target": var("x") },
        }]
    }))?;
    Ok(descriptor.compile()?)
}

/// Rules that differ in the layer they read a conformed concept in shared
/// the entity of the rule naming none (#1595). Each, as a peer stored it
/// there, is set aside and reported, and `migrate` gives each an
/// entity of its own.
async fn conformed_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let before = rule_checking_a_target(None)?.this();
    let layered = [
        rule_checking_a_target(Some("memory:"))?,
        rule_checking_a_target(Some("session:tab"))?,
    ];
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    for rule in &layered {
        assert_ne!(rule.this(), before, "a rule of its own");
        stored_under(&repo, &branch, session, rule, &before).await?;
    }
    assert_eq!(
        invalid(&branch, session).await?,
        vec![before.clone()],
        "the entity is reported"
    );
    let upgraded = branch.migrate().perform(session).await?.rules;
    let mut moved = upgraded.reinstalled.clone();
    moved.sort();
    let mut expected: Vec<_> = layered
        .iter()
        .map(|rule| (before.clone(), rule.this()))
        .collect();
    expected.sort();
    assert_eq!(moved, expected, "{upgraded:?}");
    for rule in &layered {
        assert_eq!(
            sources(&repo, session, &rule.this()).await?,
            vec![rule.stored()],
            "under its own entity"
        );
    }
    assert!(
        sources(&repo, session, &before).await?.is_empty(),
        "nothing is left under the shared one"
    );
    assert!(invalid(&branch, session).await?.is_empty());
    Ok(())
}

#[dialog_common::test]
async fn it_moves_rules_checking_a_target_in_a_layer_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    conformed_scenario(&session, &peer).await
}

/// Native only: there is no filesystem on the web, where
/// `it_moves_rules_checking_a_target_in_a_layer_on_a_volatile_branch` pins
/// the same scenario.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_moves_rules_checking_a_target_in_a_layer_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    conformed_scenario(&session, &peer).await
}

/// `log/x(this) = x`, for the target `x` of `this`, where the target has
/// `x/a`, and `x/b` in the layer the variable `layer` stands for.
fn rule_checking_a_target_in(layer: &str) -> Result<DeductiveRule> {
    let var = |name: &str| serde_json::json!({ "?": { "name": name } });
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
        "deduce": { "with": { "x": { "the": "log/x", "as": "entity:" } } },
        "when": [{
            "assert": { "with": { "target": {
                "the": "cmd.ping/target", "as": "entity:", "conforms": { "with": {
                    "a": { "the": "x/a", "as": "entity:" },
                    "b": { "the": "x/b", "as": "entity:", "in": var(layer) },
                } }
            } } },
            "where": { "this": var("this"), "target": var("x") },
        }]
    }))?;
    Ok(descriptor.compile()?)
}

/// A layer variable of a conformed concept named like a field of it, or
/// like its entity, is a layer nothing binds, as any other name is: the
/// rules are one rule, and it answers the same whichever of them is
/// installed, and in whichever order. The first two read `x/b` in the layer
/// `x/a` names, which is no layer, and answered nothing.
async fn layer_named_like_a_field_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    for order in [["a", "s"], ["s", "a"], ["this", "b"], ["b", "this"]] {
        let repo = test_repo(session, peer).await;
        let branch = repo.branch("main").open().perform(session).await?;
        let (this, target) = (Entity::new()?, Entity::new()?);
        let claim = |the: &str, of: &Entity, is: &Entity| -> Result<AttributeStatement> {
            Ok(AttributeStatement {
                the: relation(the)?,
                of: of.clone(),
                is: Value::Entity(is.clone()),
                cardinality: Some(Cardinality::One),
            })
        };
        branch
            .transaction()
            .assert(claim("cmd.ping/target", &this, &target)?)
            .assert(claim("x/a", &target, &this)?)
            .assert(claim("x/b", &target, &this)?)
            .commit()
            .publish()
            .perform(session)
            .await?;
        for layer in order {
            let rule = rule_checking_a_target_in(layer)?;
            branch
                .transaction()
                .assert(rule.clone())
                .commit()
                .publish()
                .perform(session)
                .await?;
            assert_eq!(
                derived(&repo, session, &rule).await?,
                vec![(this.clone(), Value::Entity(target.clone()))],
                "{order:?}, once `{layer}` is installed"
            );
            assert_eq!(
                sources(&repo, session, &rule.this()).await?,
                vec![rule.stored()],
                "{order:?}: one body"
            );
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_reads_a_conformed_layer_named_like_a_field_as_its_own_on_a_volatile_branch()
-> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    layer_named_like_a_field_scenario(&session, &peer).await
}

/// Native only: there is no filesystem on the web, where
/// `it_reads_a_conformed_layer_named_like_a_field_as_its_own_on_a_volatile_branch`
/// pins the same scenario.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_a_conformed_layer_named_like_a_field_as_its_own_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    layer_named_like_a_field_scenario(&session, &peer).await
}

#[dialog_common::test]
async fn it_moves_a_rule_reading_written_entries_alone_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    deduced_scenario(&session, &peer).await
}

/// Native only: the filesystem provider is the native one. The web run
/// of `it_moves_a_rule_reading_written_entries_alone_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_moves_a_rule_reading_written_entries_alone_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    deduced_scenario(&session, &peer).await
}

/// An entity that holds only bodies that move away is the identity of
/// another body stored elsewhere: the rule that reads `a` in `channel:`
/// is stored, with its indexes, under the identity of the rule that
/// reads it in any layer, which is stored under `elsewhere`. The
/// upgrade withdraws the first rule's facts from that entity and
/// installs the second there; the two conclude alike, so some of their
/// indexes are the same facts, and the upgrade leaves them there
/// whichever entity it reaches first. The rule fires, each rule's facts
/// are under its own identity and nothing under `elsewhere`, and a
/// second upgrade finds nothing.
async fn crossed_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    elsewhere: &str,
) -> Result<()> {
    let any = rule()?;
    let channel = rule_reading(Some("channel:"))?;
    let elsewhere: Entity = elsewhere.parse()?;
    assert_ne!(channel.this(), any.this(), "two rules");
    assert_eq!(
        channel.conclusion().this(),
        any.conclusion().this(),
        "that conclude alike"
    );

    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    stored_under(&repo, &branch, session, &channel, &any.this()).await?;
    stored_under(&repo, &branch, session, &any, &elsewhere).await?;

    let upgraded = branch.migrate().perform(session).await?.rules;
    let mut reinstalled = upgraded.reinstalled.clone();
    reinstalled.sort_by_key(|pair| format!("{pair:?}"));
    let mut expected = vec![
        (any.this(), channel.this()),
        (elsewhere.clone(), any.this()),
    ];
    expected.sort_by_key(|pair| format!("{pair:?}"));
    assert_eq!(reinstalled, expected, "{upgraded:?}");

    let loaded = repo.branch("main").load().perform(session).await?;
    assert_eq!(
        rule_facts(&loaded, session, &any.this()).await?,
        installed(&repo, session, &any).await?,
        "the rule of any layer, with every index, under its identity"
    );
    assert_eq!(
        rule_facts(&loaded, session, &channel.this()).await?,
        installed(&repo, session, &channel).await?,
        "the channel reader, with every index, under its identity"
    );
    assert!(
        rule_facts(&loaded, session, &elsewhere).await?.is_empty(),
        "nothing left where the rule of any layer was"
    );
    let (this, x) = seed(&branch, session).await?;
    assert_eq!(
        derived(&repo, session, &any).await?,
        vec![(this, Value::Entity(x))],
        "it fires"
    );

    let branch = repo.branch("main").load().perform(session).await?;
    let again = branch.migrate().perform(session).await?.rules;
    assert!(again.reinstalled.is_empty(), "{again:?}");
    assert!(again.rewritten.is_empty(), "{again:?}");
    Ok(())
}

/// The body `main` at `625cb310` stored for [`alike`] deducing: the
/// same entity, its two fields named the other way round.
const ALIKE_DEDUCTIVE_BEFORE: &str = "a26472756c65a2647768656e81a2657768657265a3622330a1613fa1646e616d65627e30622331a1613fa06474686973a1613fa1646e616d65647468697366617373657274a16477697468a2622330a262617367656e746974793a6374686563702f63622331a262617367656e746974793a6374686563702f6366646564756365a16477697468a1627e30a262617367656e746974793a63746865656c6f672f7866666f726d617404";

/// The body `main` at `625cb310` stored for [`alike`] asserting.
const ALIKE_INDUCTIVE_BEFORE: &str = "a26472756c65a2647768656e81a2657768657265a3622330a1613fa1646e616d65627e30622331a1613fa06474686973a1613fa1646e616d65647468697366617373657274a16477697468a2622330a262617367656e746974793a6374686563702f63622331a262617367656e746974793a6374686563702f636761737365727421a16477697468a1627e30a262617367656e746974793a63746865656c6f672f7866666f726d617404";

/// The body `main` stored for [`alike`] deducing with `c` read in
/// `channel:`, under the entity it gave [`alike`] too. The body asserting
/// is the same with `assert!` for `deduce`, as for [`alike`].
const ALIKE_CHANNEL_DEDUCTIVE_BEFORE: &str = "a26472756c65a2647768656e81a2657768657265a3622330a1613fa0622331a1613fa1646e616d65627e306474686973a1613fa1646e616d65647468697366617373657274a16477697468a2622330a262617367656e746974793a6374686563702f63622331a362617367656e746974793a62696ea167656e746974793a686368616e6e656c3a6374686563702f6366646564756365a16477697468a1627e30a262617367656e746974793a63746865656c6f672f7866666f726d617404";

/// `deduce` and `assert!` as CBOR text, which is all that tells the two
/// bodies `main` wrote for one premise apart.
const DEDUCE: &str = "66646564756365";
const ASSERT: &str = "6761737365727421";

/// A rule concluding `x` of `this` from a premise of two `p/c` fields,
/// one bound to `x` and one to a blank, under `head` (`deduce` or
/// `assert!`): a rule naming no layer whose entity is the one `main`
/// gave it, and whose body is not the one `main` wrote.
///
/// With `layer`, its field `c` is read there, which is another rule:
/// `main` stored the two under one entity.
fn alike(head: &str, layer: Option<&str>) -> serde_json::Value {
    let var = |name: &str| serde_json::json!({ "?": { "name": name } });
    let field = |the: &str| serde_json::json!({ "the": the, "as": "entity:" });
    let mut c = field("p/c");
    if let Some(layer) = layer {
        c["in"] = layer.into();
    }
    serde_json::json!({
        head: { "with": { "x": field("log/x") } },
        "when": [{
            "assert": { "with": { "c": c, "t": field("p/c") } },
            "where": { "this": var("this"), "c": var("x"), "t": { "?": {} } }
        }]
    })
}

/// The `log/x` claims the branch holds of `this`.
async fn written<S: PeerSpace>(
    repo: &Repository<dialog_credentials::Credential>,
    session: &Peer<S, Session>,
    this: &Entity,
) -> Result<Vec<Value>> {
    let branch = repo.branch("main").load().perform(session).await?;
    let facts: Vec<Fact> = branch
        .claims()
        .select(Selector::new().the("log/x".parse()?).of(this.clone()))
        .to_owned()
        .perform(session)
        .await?
        .try_collect()
        .await?;
    Ok(facts.into_iter().map(|fact| fact.is).collect())
}

/// Commits a thing naming `x` by `p/c` and answers both.
async fn named<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
) -> Result<(Entity, Entity)> {
    let (this, x) = (Entity::new()?, Entity::new()?);
    branch
        .transaction()
        .assert(AttributeStatement {
            the: relation("p/c")?,
            of: this.clone(),
            is: Value::Entity(x.clone()),
            cardinality: Some(Cardinality::Many),
        })
        .commit()
        .publish()
        .perform(session)
        .await?;
    Ok((this, x))
}

/// [`alike`] deducing or asserting.
enum Alike {
    Deductive(DeductiveRule),
    Inductive(InductiveRule),
}

impl Alike {
    fn new(inductive: bool) -> Result<Self> {
        Self::reading(inductive, None)
    }

    /// [`alike`] deducing or asserting.
    fn reading(inductive: bool, layer: Option<&str>) -> Result<Self> {
        Ok(if inductive {
            let rule: InductiveRuleDescriptor = serde_json::from_value(alike("assert!", layer))?;
            Alike::Inductive(rule.compile()?)
        } else {
            let rule: DeductiveRuleDescriptor = serde_json::from_value(alike("deduce", layer))?;
            Alike::Deductive(rule.compile()?)
        })
    }

    fn this(&self) -> Entity {
        match self {
            Alike::Deductive(rule) => rule.this(),
            Alike::Inductive(rule) => rule.this(),
        }
    }

    fn encode(&self) -> Vec<u8> {
        match self {
            Alike::Deductive(rule) => rule.encode(),
            Alike::Inductive(rule) => rule.encode(),
        }
    }

    /// What this release stores for it.
    fn stored(&self) -> Value {
        match self {
            Alike::Deductive(rule) => rule.stored(),
            Alike::Inductive(rule) => rule.stored(),
        }
    }

    /// The identity of the rule of this kind `body` holds.
    fn identity_of(&self, body: &[u8]) -> Result<Entity> {
        Ok(match self {
            Alike::Deductive(_) => DeductiveRule::decode(body)
                .map_err(anyhow::Error::msg)?
                .this(),
            Alike::Inductive(_) => InductiveRule::decode(body)
                .map_err(anyhow::Error::msg)?
                .this(),
        })
    }

    /// The body `main` stored for this rule.
    fn before(&self) -> Vec<u8> {
        unhex(match self {
            Alike::Deductive(_) => ALIKE_DEDUCTIVE_BEFORE,
            Alike::Inductive(_) => ALIKE_INDUCTIVE_BEFORE,
        })
    }

    /// The body `main` stored for this rule read in `channel:`.
    fn before_in_channel(&self) -> Vec<u8> {
        unhex(&match self {
            Alike::Deductive(_) => ALIKE_CHANNEL_DEDUCTIVE_BEFORE.to_string(),
            Alike::Inductive(_) => ALIKE_CHANNEL_DEDUCTIVE_BEFORE.replace(DEDUCE, ASSERT),
        })
    }

    /// The `dialog.rule/*` facts installing the rule writes, read from a
    /// branch of `repo` of its own.
    async fn installed<S: PeerSpace>(
        &self,
        repo: &Repository<dialog_credentials::Credential>,
        session: &Peer<S, Session>,
    ) -> Result<Vec<(String, Value)>> {
        let name = format!("installed-{}", self.this().to_string().replace(':', "-"));
        let scratch = repo.branch(name.as_str()).open().perform(session).await?;
        self.write(&scratch, session, false).await?;
        rule_facts(&scratch, session, &self.this()).await
    }

    /// Asserts the rule on `branch`, or retracts it.
    async fn write<S: PeerSpace>(
        &self,
        branch: &Branch,
        session: &Peer<S, Session>,
        retract: bool,
    ) -> Result<()> {
        let transaction = branch.transaction();
        let transaction = match (self, retract) {
            (Alike::Deductive(rule), false) => transaction.assert(rule),
            (Alike::Deductive(rule), true) => transaction.retract(rule),
            (Alike::Inductive(rule), false) => transaction.assert(rule),
            (Alike::Inductive(rule), true) => transaction.retract(rule),
        };
        transaction.commit().publish().perform(session).await?;
        Ok(())
    }

    /// Whether the rule fires for a thing committed now: the deducing
    /// rule concludes its `x`, the asserting rule writes it. The thing goes
    /// again: a rule that writes and names no end is refused where one stands
    /// that it has not acted on.
    async fn fires<S: PeerSpace>(
        &self,
        repo: &Repository<dialog_credentials::Credential>,
        branch: &Branch,
        session: &Peer<S, Session>,
    ) -> Result<bool> {
        let (this, x) = named(branch, session).await?;
        let x = Value::Entity(x);
        Ok(match self {
            Alike::Deductive(rule) => derived(repo, session, rule).await?.contains(&(this, x)),
            Alike::Inductive(_) => {
                let fired = written(repo, session, &this).await?.contains(&x);
                if !fired {
                    // A rule installed later would act on it, and it goes on
                    // holding: the commit refuses such a rule.
                    let held = AttributeStatement {
                        the: relation("p/c")?,
                        of: this,
                        is: x,
                        cardinality: Some(Cardinality::Many),
                    };
                    let branch = repo.branch("main").load().perform(session).await?;
                    let transaction = branch.transaction().retract(held);
                    transaction.commit().publish().perform(session).await?;
                }
                fired
            }
        })
    }
}

/// The entity of [`alike`] deducing, and its two bodies: the one `main` wrote
/// and the one this release writes.
pub(super) fn in_two_bodies() -> Result<(Entity, [Value; 2])> {
    let rule = Alike::new(false)?;
    Ok((rule.this(), [Value::Bytes(rule.before()), rule.stored()]))
}

/// A replica on `main` installed [`alike`] under the entity this release
/// gives it too, but with the body `main` wrote, which waits for
/// `migrate`: the rule does not fire. When `reinstall`, this release installs it again before
/// `migrate` runs, and the entity holds two bodies, with which the
/// rule fires. When `retract`, the rule is then retracted, which
/// withdraws every body stored for it, `main`'s too, and every index:
/// nothing is left under the entity.
///
/// `migrate` reads `main`'s body as an earlier spelling of the rule
/// stored under its identity, and rewrites it: one body is left, with the
/// rule's indexes, and the rule fires. A retracted rule left nothing for
/// the upgrade to read, and stays retracted.
async fn two_bodies_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    inductive: bool,
    reinstall: bool,
    retract: bool,
) -> Result<()> {
    let rule = Alike::new(inductive)?;
    let before = rule.before();
    let entity = rule.this();
    assert_eq!(
        rule.identity_of(&before)?,
        entity,
        "one entity on main and here"
    );
    assert_ne!(before, rule.encode(), "two bodies");

    let repo = test_repo(session, peer).await;
    let scratch = repo.branch("scratch").open().perform(session).await?;
    rule.write(&scratch, session, false).await?;
    let mut changes = Changes::new();
    for (the, is) in rule_facts(&scratch, session, &entity).await? {
        let is = if the == source_attr().as_str() {
            Value::Bytes(before.clone())
        } else {
            is
        };
        AttributeStatement {
            the: relation(&the)?,
            of: entity.clone(),
            is,
            cardinality: Some(Cardinality::Many),
        }
        .assert(&mut changes);
    }
    let branch = repo.branch("main").open().perform(session).await?;
    arrive(&branch, session, changes).await?;
    branch.refresh(session).await?;
    assert_eq!(
        sources(&repo, session, &entity).await?,
        vec![Value::Bytes(before.clone())]
    );
    assert!(
        !rule.fires(&repo, &branch, session).await?,
        "the body main wrote waits for the upgrade"
    );

    if reinstall {
        rule.write(&branch, session, false).await?;
        let mut held = sources(&repo, session, &entity).await?;
        held.sort_by_key(|value| format!("{value:?}"));
        let mut both = vec![Value::Bytes(before.clone()), rule.stored()];
        both.sort_by_key(|value| format!("{value:?}"));
        assert_eq!(held, both, "installed again, the entity holds both bodies");
        assert!(
            rule.fires(&repo, &branch, session).await?,
            "beside each other, the rule fires"
        );
        let reported = errors(&branch, session, &entity).await?;
        assert!(
            matches!(reported.as_slice(), [why] if why.starts_with("beside: ") && why.contains("older: ")),
            "main's body is reported until the upgrade: {reported:?}"
        );
    }
    if retract {
        rule.write(&branch, session, true).await?;
        let branch = repo.branch("main").load().perform(session).await?;
        assert_eq!(
            rule_facts(&branch, session, &entity).await?,
            Vec::<(String, Value)>::new(),
            "retracting the rule withdraws every body stored for it, and its indexes"
        );
        assert!(
            !rule.fires(&repo, &branch, session).await?,
            "the rule derives nothing"
        );
    }
    let branch = repo.branch("main").load().perform(session).await?;
    let upgraded = branch.migrate().perform(session).await?.rules;
    assert!(upgraded.reinstalled.is_empty(), "{upgraded:?}");
    assert!(upgraded.undecodable.is_empty(), "{upgraded:?}");
    if retract {
        assert!(upgraded.rewritten.is_empty(), "{upgraded:?}");
        assert_eq!(upgraded.revision, None, "the upgrade finds nothing");
        let branch = repo.branch("main").load().perform(session).await?;
        assert_eq!(
            rule_facts(&branch, session, &entity).await?,
            Vec::<(String, Value)>::new(),
            "nothing is installed again"
        );
        assert!(
            !rule.fires(&repo, &branch, session).await?,
            "and the retracted rule stays retracted"
        );
    } else {
        assert_eq!(upgraded.rewritten, vec![entity.clone()], "{upgraded:?}");
        assert_eq!(
            sources(&repo, session, &entity).await?,
            vec![rule.stored()],
            "the upgrade leaves the one body this release writes"
        );
        assert!(
            rule.fires(&repo, &branch, session).await?,
            "and the rule fires"
        );
    }
    let branch = repo.branch("main").load().perform(session).await?;
    let again = branch.migrate().perform(session).await?.rules;
    assert!(again.rewritten.is_empty(), "{again:?}");
    assert!(again.reinstalled.is_empty(), "{again:?}");
    assert_eq!(again.revision, None, "a second upgrade finds nothing");
    Ok(())
}

/// Lands on `branch`, under `entity`, the `dialog.rule/*` facts `facts`,
/// as a replica on `main` wrote them.
async fn landed<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    entity: &Entity,
    facts: Vec<(String, Value)>,
) -> Result<()> {
    let mut changes = Changes::new();
    for (the, is) in facts {
        AttributeStatement {
            the: relation(&the)?,
            of: entity.clone(),
            is,
            cardinality: Some(Cardinality::Many),
        }
        .assert(&mut changes);
    }
    arrive(branch, session, changes).await?;
    branch.refresh(session).await?;
    Ok(())
}

/// `main` gave [`alike`] and the same rule reading `c` in `channel:` one
/// entity, the identity this release gives [`alike`], and stored both
/// bodies there with the indexes the two share.
///
/// When `here` is false, the replica on `main` retracted the `channel:`
/// reader, which took its body and the shared indexes: the entity holds
/// `alike`'s body alone. `migrate` reads it as the rule belonging
/// under the entity and installs it, so it fires.
///
/// When `here` is true, both arrive and `alike` is retracted on this
/// release: its body goes, and the `channel:` reader's body stays, a body
/// of another rule, with the indexes it writes. `migrate` then moves
/// that body under its own identity and leaves nothing under the entity:
/// `alike` stays retracted.
///
/// A second upgrade finds nothing either way.
async fn siblings_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    inductive: bool,
    here: bool,
) -> Result<()> {
    let rule = Alike::new(inductive)?;
    let channel = Alike::reading(inductive, Some("channel:"))?;
    let entity = rule.this();
    let (before, before_in_channel) = (rule.before(), rule.before_in_channel());
    assert_eq!(rule.identity_of(&before)?, entity, "main's body of alike");
    assert_eq!(
        channel.identity_of(&before_in_channel)?,
        channel.this(),
        "main's body of the channel reader"
    );
    assert_ne!(channel.this(), entity, "two rules here");

    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let source = source_attr().as_str().to_string();
    if here {
        let mut facts: Vec<(String, Value)> = rule
            .installed(&repo, session)
            .await?
            .into_iter()
            .filter(|(the, _)| *the != source)
            .collect();
        facts.push((source.clone(), Value::Bytes(before.clone())));
        facts.push((source.clone(), Value::Bytes(before_in_channel.clone())));
        landed(&branch, session, &entity, facts).await?;
        rule.write(&branch, session, true).await?;
        let branch = repo.branch("main").load().perform(session).await?;
        let indexes: Vec<(String, Value)> = channel
            .installed(&repo, session)
            .await?
            .into_iter()
            .filter(|(the, _)| *the != source)
            .collect();
        let mut expected = indexes;
        expected.push((source.clone(), Value::Bytes(before_in_channel.clone())));
        expected.sort_by_key(|fact| format!("{fact:?}"));
        assert_eq!(
            rule_facts(&branch, session, &entity).await?,
            expected,
            "the retraction leaves the other rule's body and the indexes it writes"
        );
    } else {
        landed(
            &branch,
            session,
            &entity,
            vec![(source.clone(), Value::Bytes(before.clone()))],
        )
        .await?;
    }

    let branch = repo.branch("main").load().perform(session).await?;
    let upgraded = branch.migrate().perform(session).await?.rules;
    assert!(upgraded.undecodable.is_empty(), "{upgraded:?}");
    let branch = repo.branch("main").load().perform(session).await?;
    if here {
        assert_eq!(
            upgraded.reinstalled,
            vec![(entity.clone(), channel.this())],
            "{upgraded:?}"
        );
        assert!(upgraded.rewritten.is_empty(), "{upgraded:?}");
        assert_eq!(
            rule_facts(&branch, session, &entity).await?,
            Vec::<(String, Value)>::new(),
            "nothing is left under the retracted rule's entity"
        );
        assert_eq!(
            rule_facts(&branch, session, &channel.this()).await?,
            channel.installed(&repo, session).await?,
            "the other rule is installed under its identity"
        );
        assert!(
            !rule.fires(&repo, &branch, session).await?,
            "the retracted rule stays retracted"
        );
    } else {
        assert!(upgraded.reinstalled.is_empty(), "{upgraded:?}");
        assert_eq!(upgraded.rewritten, vec![entity.clone()], "{upgraded:?}");
        assert_eq!(
            rule_facts(&branch, session, &entity).await?,
            rule.installed(&repo, session).await?,
            "the rule main kept is installed, with every index"
        );
        assert!(rule.fires(&repo, &branch, session).await?, "and it fires");
    }
    let branch = repo.branch("main").load().perform(session).await?;
    let again = branch.migrate().perform(session).await?.rules;
    assert_eq!(
        again.revision, None,
        "a second upgrade finds nothing: {again:?}"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_keeps_a_rule_main_stored_beside_a_sibling_on_a_volatile_branch() -> Result<()> {
    for inductive in [false, true] {
        for here in [false, true] {
            let (session, peer) = test_session_with_peer().await;
            siblings_scenario(&session, &peer, inductive, here).await?;
        }
    }
    Ok(())
}

/// Native only: the filesystem provider is the native one. The web run
/// of `it_keeps_a_rule_main_stored_beside_a_sibling_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_keeps_a_rule_main_stored_beside_a_sibling_on_a_filesystem_branch() -> Result<()> {
    for inductive in [false, true] {
        for here in [false, true] {
            let root = tempfile::tempdir()?;
            let (session, peer) = filesystem_session_with_peer(root.path()).await?;
            siblings_scenario(&session, &peer, inductive, here).await?;
        }
    }
    Ok(())
}

/// A rule `main` stored arrives in two syncs: its body first, and the
/// upgrade runs, then its indexes. The upgrade installs the rule from the
/// body alone, so the indexes land beside a body, and the rule fires
/// before and after they do. A second upgrade finds nothing.
async fn body_first_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    inductive: bool,
) -> Result<()> {
    let rule = Alike::new(inductive)?;
    let entity = rule.this();
    let repo = test_repo(session, peer).await;
    let source = source_attr().as_str().to_string();
    let indexes: Vec<(String, Value)> = rule
        .installed(&repo, session)
        .await?
        .into_iter()
        .filter(|(the, _)| *the != source)
        .collect();
    let branch = repo.branch("main").open().perform(session).await?;
    landed(
        &branch,
        session,
        &entity,
        vec![(source.clone(), Value::Bytes(rule.before()))],
    )
    .await?;
    let upgraded = branch.migrate().perform(session).await?.rules;
    assert_eq!(upgraded.rewritten, vec![entity.clone()], "{upgraded:?}");
    let branch = repo.branch("main").load().perform(session).await?;
    assert!(
        rule.fires(&repo, &branch, session).await?,
        "installed from its body"
    );

    landed(&branch, session, &entity, indexes).await?;
    let branch = repo.branch("main").load().perform(session).await?;
    assert_eq!(
        rule_facts(&branch, session, &entity).await?,
        rule.installed(&repo, session).await?,
        "the indexes land beside the body"
    );
    assert!(
        rule.fires(&repo, &branch, session).await?,
        "and the rule fires"
    );
    let again = branch.migrate().perform(session).await?.rules;
    assert_eq!(
        again.revision, None,
        "a second upgrade finds nothing: {again:?}"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_installs_a_rule_whose_body_arrives_before_its_indexes_on_a_volatile_branch()
-> Result<()> {
    for inductive in [false, true] {
        let (session, peer) = test_session_with_peer().await;
        body_first_scenario(&session, &peer, inductive).await?;
    }
    Ok(())
}

/// Native only: the filesystem provider is the native one. The web run
/// of `it_installs_a_rule_whose_body_arrives_before_its_indexes_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_installs_a_rule_whose_body_arrives_before_its_indexes_on_a_filesystem_branch()
-> Result<()> {
    for inductive in [false, true] {
        let root = tempfile::tempdir()?;
        let (session, peer) = filesystem_session_with_peer(root.path()).await?;
        body_first_scenario(&session, &peer, inductive).await?;
    }
    Ok(())
}

#[dialog_common::test]
async fn it_keeps_one_body_of_a_rule_main_stored_otherwise_on_a_volatile_branch() -> Result<()> {
    for inductive in [false, true] {
        for (reinstall, retract) in [(true, false), (true, true), (false, false), (false, true)] {
            let (session, peer) = test_session_with_peer().await;
            two_bodies_scenario(&session, &peer, inductive, reinstall, retract).await?;
        }
    }
    Ok(())
}

/// Native only: the filesystem provider is the native one. The web run
/// of `it_keeps_one_body_of_a_rule_main_stored_otherwise_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_keeps_one_body_of_a_rule_main_stored_otherwise_on_a_filesystem_branch() -> Result<()> {
    for inductive in [false, true] {
        for (reinstall, retract) in [(true, false), (true, true), (false, false), (false, true)] {
            let root = tempfile::tempdir()?;
            let (session, peer) = filesystem_session_with_peer(root.path()).await?;
            two_bodies_scenario(&session, &peer, inductive, reinstall, retract).await?;
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_moves_a_rule_reading_two_fields_of_one_attribute_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    moved_scenario(&session, &peer).await
}

/// Native only: the filesystem provider is the native one. The web run
/// of `it_moves_a_rule_reading_two_fields_of_one_attribute_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_moves_a_rule_reading_two_fields_of_one_attribute_on_a_filesystem_branch() -> Result<()>
{
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    moved_scenario(&session, &peer).await
}

#[dialog_common::test]
async fn it_keeps_the_indexes_of_a_rule_moved_onto_an_entity_reached_first_on_a_volatile_branch()
-> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    crossed_scenario(&session, &peer, FIRST).await
}

#[dialog_common::test]
async fn it_keeps_the_indexes_of_a_rule_moved_onto_an_entity_reached_last_on_a_volatile_branch()
-> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    crossed_scenario(&session, &peer, LAST).await
}

/// Native only: the filesystem provider is the native one. The web run
/// of `it_keeps_the_indexes_of_a_rule_moved_onto_an_entity_reached_first_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_keeps_the_indexes_of_a_rule_moved_onto_an_entity_reached_first_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    crossed_scenario(&session, &peer, FIRST).await
}

/// Native only: the filesystem provider is the native one. The web run
/// of `it_keeps_the_indexes_of_a_rule_moved_onto_an_entity_reached_last_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_keeps_the_indexes_of_a_rule_moved_onto_an_entity_reached_last_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    crossed_scenario(&session, &peer, LAST).await
}

/// Migrate `branch`, withdrawing the one rule an earlier release stored on it,
/// which is under `entity`, as an application withdraws its own library.
pub(super) async fn withdraw_stored<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    entity: &Entity,
) -> Result<()> {
    let migration = branch.migration().perform(session).await?;
    let migration = migration.context("the branch has a head")?;
    let [stored] = migration.rules.as_slice() else {
        anyhow::bail!(
            "one rule is stored in an earlier form: {:?}",
            migration.rules
        );
    };
    assert_eq!(stored.entity(), entity);
    let transaction = migration.batch.transaction().retract(stored.clone());
    let batch = transaction.commit().perform(session).await?;
    batch.migrate().perform(session).await?;
    Ok(())
}

/// `main` stored the rule reading `c` in `channel:` under the entity this
/// release gives [`alike`], its body with the indexes this release writes
/// for it. The migration lists it as stored under that entity, and retracting
/// it there withdraws the body with every index, so nothing is left to install
/// again, under either entity.
async fn retracted_before_the_upgrade_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    inductive: bool,
) -> Result<()> {
    let elsewhere = Alike::new(inductive)?.this();
    let rule = Alike::reading(inductive, Some("channel:"))?;
    assert_ne!(rule.this(), elsewhere, "the rule moved");
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let source = source_attr().as_str().to_string();
    let mut facts: Vec<(String, Value)> = rule
        .installed(&repo, session)
        .await?
        .into_iter()
        .filter(|(the, _)| *the != source)
        .collect();
    facts.push((source, Value::Bytes(rule.before_in_channel())));
    landed(&branch, session, &elsewhere, facts).await?;

    withdraw_stored(&branch, session, &elsewhere).await?;
    let branch = repo.branch("main").load().perform(session).await?;
    assert_eq!(
        rule_facts(&branch, session, &elsewhere).await?,
        Vec::<(String, Value)>::new(),
        "the retraction withdraws the body main stored, and its indexes"
    );
    assert!(
        !rule.fires(&repo, &branch, session).await?,
        "the rule derives nothing"
    );

    let upgraded = branch.migrate().perform(session).await?.rules;
    assert!(upgraded.reinstalled.is_empty(), "{upgraded:?}");
    assert!(upgraded.rewritten.is_empty(), "{upgraded:?}");
    assert_eq!(upgraded.revision, None, "the upgrade finds nothing");
    let branch = repo.branch("main").load().perform(session).await?;
    assert_eq!(
        rule_facts(&branch, session, &rule.this()).await?,
        Vec::<(String, Value)>::new(),
        "nothing is installed under the rule's identity"
    );
    assert!(
        !rule.fires(&repo, &branch, session).await?,
        "and the retracted rule stays retracted"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_withdraws_a_moved_rule_retracted_before_the_upgrade_on_a_volatile_branch() -> Result<()>
{
    for inductive in [false, true] {
        let (session, peer) = test_session_with_peer().await;
        retracted_before_the_upgrade_scenario(&session, &peer, inductive).await?;
    }
    Ok(())
}

/// Native only: the filesystem provider is the native one. The web run
/// of `it_withdraws_a_moved_rule_retracted_before_the_upgrade_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_withdraws_a_moved_rule_retracted_before_the_upgrade_on_a_filesystem_branch()
-> Result<()> {
    for inductive in [false, true] {
        let root = tempfile::tempdir()?;
        let (session, peer) = filesystem_session_with_peer(root.path()).await?;
        retracted_before_the_upgrade_scenario(&session, &peer, inductive).await?;
    }
    Ok(())
}

/// The entity this release gives [`alike`] holds two of its bodies,
/// `main`'s and this release's, with its indexes, and the rule fires.
/// One body is retracted by a statement: each body stored for the rule
/// is withdrawn, and with the last one every index under the entity. (A
/// rule's firing retracts none: no rule writes a rule's storage, R39,
/// `reserved_names_tests`.) Nothing is left, the rule derives nothing, and
/// `migrate` finds nothing to install again.
async fn withdrawn_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    inductive: bool,
) -> Result<()> {
    let rule = Alike::new(inductive)?;
    let entity = rule.this();
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    landed(
        &branch,
        session,
        &entity,
        vec![(
            source_attr().as_str().to_string(),
            Value::Bytes(rule.before()),
        )],
    )
    .await?;
    rule.write(&branch, session, false).await?;
    assert_eq!(sources(&repo, session, &entity).await?.len(), 2);
    assert!(rule.fires(&repo, &branch, session).await?);

    let transaction = branch.transaction().retract(as_written(
        source_attr().as_str(),
        &entity,
        Value::Bytes(rule.before()),
    )?);
    transaction.commit().publish().perform(session).await?;

    let branch = repo.branch("main").load().perform(session).await?;
    assert_eq!(
        rule_facts(&branch, session, &entity).await?,
        Vec::<(String, Value)>::new(),
        "a statement withdraws every body of the rule and its indexes"
    );
    assert!(
        !rule.fires(&repo, &branch, session).await?,
        "the rule derives nothing"
    );
    let upgraded = branch.migrate().perform(session).await?.rules;
    assert_eq!(
        upgraded.revision, None,
        "the upgrade finds nothing: {upgraded:?}"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_withdraws_every_body_of_a_rule_one_retraction_names_on_a_volatile_branch() -> Result<()>
{
    for inductive in [false, true] {
        let (session, peer) = test_session_with_peer().await;
        withdrawn_scenario(&session, &peer, inductive).await?;
    }
    Ok(())
}

/// Native only: the filesystem provider is the native one. The web run
/// of `it_withdraws_every_body_of_a_rule_one_retraction_names_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_withdraws_every_body_of_a_rule_one_retraction_names_on_a_filesystem_branch()
-> Result<()> {
    for inductive in [false, true] {
        let root = tempfile::tempdir()?;
        let (session, peer) = filesystem_session_with_peer(root.path()).await?;
        withdrawn_scenario(&session, &peer, inductive).await?;
    }
    Ok(())
}

/// The entity this release gives [`alike`] holds `main`'s body of it and
/// `main`'s body of the rule reading `c` in `channel:`, with the indexes
/// the two share. One commit, on the branch or through a stack when
/// `stacked`, retracts [`alike`], asserts a note on the entity, and
/// retracts the `channel:` reader's body by a statement. The retraction
/// of [`alike`] keeps the indexes the `channel:` reader's body still
/// writes, and that body's retraction then withdraws them: nothing of
/// either rule is left under the entity, the note stays, neither rule
/// derives anything, and `migrate` finds nothing to install again.
async fn sibling_withdrawn_after_the_rule_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    inductive: bool,
    stacked: bool,
) -> Result<()> {
    let rule = Alike::new(inductive)?;
    let channel = Alike::reading(inductive, Some("channel:"))?;
    let entity = rule.this();
    let source = source_attr().as_str().to_string();
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let mut facts: Vec<(String, Value)> = rule
        .installed(&repo, session)
        .await?
        .into_iter()
        .filter(|(the, _)| *the != source)
        .collect();
    facts.push((source.clone(), Value::Bytes(rule.before())));
    facts.push((source.clone(), Value::Bytes(rule.before_in_channel())));
    landed(&branch, session, &entity, facts).await?;
    let statement = as_written;
    let note = Value::String("kept".into());
    let killed = Value::Bytes(rule.before_in_channel());
    let noted = statement("note/label", &entity, note.clone())?;
    let sibling_body = statement(&source, &entity, killed)?;
    // One commit's writes, on a branch's transaction or a stack's.
    macro_rules! commit {
        ($transaction:expr) => {{
            let transaction = match &rule {
                Alike::Deductive(rule) => $transaction.retract(rule),
                Alike::Inductive(rule) => $transaction.retract(rule),
            };
            let transaction = transaction.assert(noted).retract(sibling_body);
            transaction.commit().publish().perform(session).await?;
        }};
    }
    if stacked {
        let stack = branch.stack().perform(session).await?;
        commit!(stack.transaction());
    } else {
        commit!(branch.transaction());
    }

    let branch = repo.branch("main").load().perform(session).await?;
    let held = |of: &Entity| {
        let selector = Selector::new().of(of.clone());
        let branch = &branch;
        async move {
            let facts: Vec<Fact> = branch
                .claims()
                .select(selector)
                .to_owned()
                .perform(session)
                .await?
                .try_collect()
                .await?;
            let mut facts: Vec<(String, Value)> = facts
                .into_iter()
                .map(|fact| (fact.the.as_str().to_string(), fact.is))
                .collect();
            facts.sort_by_key(|fact| format!("{fact:?}"));
            anyhow::Ok(facts)
        }
    };
    let case = format!("stacked {stacked}");
    assert_eq!(
        held(&entity).await?,
        vec![("note/label".to_string(), note)],
        "{case}: no body and no index is left under the entity, and the note stays"
    );
    assert!(
        !rule.fires(&repo, &branch, session).await?,
        "{case}: the retracted rule derives nothing"
    );
    assert!(
        !channel.fires(&repo, &branch, session).await?,
        "{case}: the channel: reader derives nothing"
    );
    let upgraded = branch.migrate().perform(session).await?.rules;
    assert_eq!(
        upgraded.revision, None,
        "{case}: the upgrade finds nothing: {upgraded:?}"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_withdraws_the_indexes_a_sibling_body_kept_once_a_commit_retracts_it_too_on_a_volatile_branch()
-> Result<()> {
    for inductive in [false, true] {
        for stacked in [false, true] {
            let (session, peer) = test_session_with_peer().await;
            sibling_withdrawn_after_the_rule_scenario(&session, &peer, inductive, stacked).await?;
        }
    }
    Ok(())
}

/// Native only: the filesystem provider is the native one. The web run
/// of `it_withdraws_the_indexes_a_sibling_body_kept_once_a_commit_retracts_it_too_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_withdraws_the_indexes_a_sibling_body_kept_once_a_commit_retracts_it_too_on_a_filesystem_branch()
-> Result<()> {
    for inductive in [false, true] {
        for stacked in [false, true] {
            let root = tempfile::tempdir()?;
            let (session, peer) = filesystem_session_with_peer(root.path()).await?;
            sibling_withdrawn_after_the_rule_scenario(&session, &peer, inductive, stacked).await?;
        }
    }
    Ok(())
}

/// `main` stored the rule reading `c` in `channel:` under another entity than
/// its identity here, and only its body arrived, without the indexes stored
/// beside it (a sync cut short). Retracting the rule on this release before
/// `migrate` runs finds the body by what it is, and nothing is left for
/// the upgrade to install again.
async fn body_without_indexes_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    inductive: bool,
) -> Result<()> {
    let rule = Alike::reading(inductive, Some("channel:"))?;
    let elsewhere: Entity = FIRST.parse()?;
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    landed(
        &branch,
        session,
        &elsewhere,
        vec![(source_attr().as_str().to_string(), rule.stored())],
    )
    .await?;

    rule.write(&branch, session, true).await?;
    let branch = repo.branch("main").load().perform(session).await?;
    assert_eq!(
        sources(&repo, session, &elsewhere).await?,
        Vec::<Value>::new(),
        "the body indexed nowhere is found, and goes"
    );
    let upgraded = branch.migrate().perform(session).await?.rules;
    assert!(
        upgraded.reinstalled.is_empty(),
        "the upgrade leaves the retracted rule out: {upgraded:?}"
    );
    let branch = repo.branch("main").load().perform(session).await?;
    assert!(
        rule_facts(&branch, session, &rule.this()).await?.is_empty(),
        "nothing of the rule is left"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_withdraws_a_moved_rule_retracted_before_its_indexes_arrive_on_a_volatile_branch()
-> Result<()> {
    for inductive in [false, true] {
        let (session, peer) = test_session_with_peer().await;
        body_without_indexes_scenario(&session, &peer, inductive).await?;
    }
    Ok(())
}

/// Native only: the filesystem provider is the native one. The web run
/// of `it_withdraws_a_moved_rule_retracted_before_its_indexes_arrive_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_withdraws_a_moved_rule_retracted_before_its_indexes_arrive_on_a_filesystem_branch()
-> Result<()> {
    for inductive in [false, true] {
        let root = tempfile::tempdir()?;
        let (session, peer) = filesystem_session_with_peer(root.path()).await?;
        body_without_indexes_scenario(&session, &peer, inductive).await?;
    }
    Ok(())
}

/// What a stack's query derives through `rule`.
async fn stack_derived<S: PeerSpace>(
    stack: &Stack,
    session: &Peer<S, Session>,
    rule: &DeductiveRule,
) -> Result<usize> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("x".into(), Term::var("x"));
    let rows = stack
        .query()
        .select(ConceptQuery {
            predicate: rule.conclusion().clone(),
            terms,
        })
        .perform(session)
        .try_vec()
        .await?;
    Ok(rows.len())
}

/// A stack's own layer holds [`alike`] as this release installs it, and the
/// rule derives for the stack's query. Retracting the rule in the layer
/// retracts its body and every index, and the rule derives nothing. When
/// `main_body`, the body `main` wrote is beside it, and the commit is
/// refused: no upgrade reads a layer.
async fn layer_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    main_body: bool,
) -> Result<()> {
    let rule = Alike::new(false)?;
    let Alike::Deductive(deductive) = &rule else {
        unreachable!("a deducing rule")
    };
    let entity = rule.this();
    let repo = test_repo(session, peer).await;
    let mut facts = rule.installed(&repo, session).await?;
    if main_body {
        facts.push((
            source_attr().as_str().to_string(),
            Value::Bytes(rule.before()),
        ));
    }
    let branch = repo.branch("main").open().perform(session).await?;
    named(&branch, session).await?;
    let stack = branch.stack().perform(session).await?;
    let mut changes = Changes::new();
    // As the engine wrote them: an application writes no rule's
    // storage (R39).
    for (the, is) in facts {
        changes.record_in(
            session_layer(),
            relation(&the)?.into(),
            entity.clone(),
            is,
            dialog_corpus::Cardinality::Many,
        );
    }
    let installed = stack
        .transaction()
        .integrate(changes)
        .commit()
        .publish()
        .perform(session)
        .await;
    if main_body {
        assert!(
            matches!(
                &installed,
                Err(CommitError::InvalidRule { rule, reason: RuleError::Older { .. } })
                    if *rule == entity
            ),
            "{installed:?}"
        );
        assert_eq!(
            stack_derived(&stack, session, deductive).await?,
            0,
            "nothing of the rule is written"
        );
        return Ok(());
    }
    installed?;
    assert_eq!(
        stack_derived(&stack, session, deductive).await?,
        1,
        "the rule in the layer derives"
    );

    stack
        .transaction()
        .retract(deductive.at(session_layer()))
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert_eq!(
        stack_derived(&stack, session, deductive).await?,
        0,
        "retracted in the layer, the rule derives nothing"
    );
    let own = stack
        .layer(&session_layer())
        .and_then(|layer| layer.ephemeral().cloned())
        .expect("every stack holds its own layer");
    let left: Vec<Value> = own
        .scan(&Selector::new().of(entity.clone()))
        .into_iter()
        .map(|fact| fact.is)
        .collect();
    assert_eq!(left, vec![], "what the layer holds of the rule");
    Ok(())
}

#[dialog_common::test]
async fn it_retracts_a_rule_in_a_layer_on_a_volatile_branch() -> Result<()> {
    for main_body in [false, true] {
        let (session, peer) = test_session_with_peer().await;
        layer_scenario(&session, &peer, main_body).await?;
    }
    Ok(())
}

/// Native only: the filesystem provider is the native one. The web run
/// of `it_retracts_a_rule_in_a_layer_on_a_volatile_branch` pins the same
/// scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_retracts_a_rule_in_a_layer_on_a_filesystem_branch() -> Result<()> {
    for main_body in [false, true] {
        let root = tempfile::tempdir()?;
        let (session, peer) = filesystem_session_with_peer(root.path()).await?;
        layer_scenario(&session, &peer, main_body).await?;
    }
    Ok(())
}
