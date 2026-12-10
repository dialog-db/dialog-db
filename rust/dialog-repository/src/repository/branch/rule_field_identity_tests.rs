//! A rule that names no layer but reads two fields of one attribute in
//! one premise moves to a new entity. The release before this one gave
//! such a rule an identity that depended on how its fields were named;
//! this one reads them by what they bind. A replica on that release
//! holds the rule under the entity it gave it, where this release does
//! not look, until `Branch::upgrade_rules` stores it under its own.
//! Run on the volatile and the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Changes, Entity, Fact, Relation as CorpusRelation, Selector, Value};
use dialog_corpus::{Statement as _, Update as _, selector::Constrained};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::concept::query::ConceptQuery;
use dialog_query::query::Output as _;
use dialog_query::rule::{DeductiveRuleDescriptor, InductiveRuleDescriptor};
use dialog_query::{
    AttributeStatement, Cardinality, DeductiveRule, InductiveRule, Parameters, Relation, Term,
};
use futures_util::TryStreamExt as _;

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};
use crate::rules::source_attr;
use crate::{Branch, Repository, Stack, session_layer};

mod settled_places;
mod withdrawal_oracle;

/// The entity `main` at `11a13275` stored the rule under.
const ENTITY_BEFORE: &str = "rule:8o28babUbUxfXrtPyusJ93JF35SXbJvtEaBAcWj18eBC";

/// The entity this release stores it under: its head hashed as the set
/// of writes it makes. (Spelled with its head as a concept, as #974
/// spelled it, it was `rule:5uba3rKQvxednDzW9aipRmU6HMy4SY9fPZjujgsfBYCj`.)
const ENTITY: &str = "rule:2HGEEs1nBSq5zRPdB4f4gpNVn9ibKuN57aaoHiKepz3T";

/// The body `main` at `11a13275` stored.
const BODY_BEFORE: &str = "a26472756c65a2647768656e83a2657768657265a2622330a1613fa1646e616d65627e326474686973a1613fa1646e616d65627e3066617373657274a16477697468a1622330a262617367656e746974793a6374686563702f6ba2657768657265a2622330a1613fa1646e616d65627e326474686973a1613fa1646e616d65627e3166617373657274a16477697468a1622330a262617367656e746974793a6374686563702f6ba2657768657265a3622330a1613fa1646e616d65627e31622331a1613fa1646e616d65627e306474686973a1613fa1646e616d65647468697366617373657274a16477697468a2622330a262617367656e746974793a6374686563702f63622331a262617367656e746974793a6374686563702f6366646564756365a16477697468a1627e32a262617367656e746974793a63746865656c6f672f7866666f726d617404";

/// Sorts before the rule's identity.
const FIRST: &str = "rule:11111111111111111111111111111111";

/// Sorts after it.
const LAST: &str = "rule:zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz";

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
        AttributeStatement {
            the: relation(&the)?,
            of: entity.clone(),
            is,
            cause: None,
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
            cause: None,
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
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("x".into(), Term::var("x"));
    let rows = branch
        .query()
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
/// nothing is stored under its identity. `upgrade_rules` moves it there,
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
        cause: None,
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

    let upgraded = branch.upgrade_rules().perform(session).await?;
    assert_eq!(
        upgraded.reinstalled,
        vec![(before.clone(), rule.this())],
        "{upgraded:?}"
    );
    assert_eq!(
        sources(&repo, session, &rule.this()).await?,
        vec![Value::Bytes(rule.encode())],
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
    let again = branch.upgrade_rules().perform(session).await?;
    assert!(again.reinstalled.is_empty(), "{again:?}");
    assert!(again.rewritten.is_empty(), "{again:?}");
    Ok(())
}

/// An entity that holds only bodies that move away is the identity of
/// another body stored elsewhere: the rule that reads `a` in `control:`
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
    let control = rule_reading(Some("control:"))?;
    let elsewhere: Entity = elsewhere.parse()?;
    assert_ne!(control.this(), any.this(), "two rules");
    assert_eq!(
        control.conclusion().this(),
        any.conclusion().this(),
        "that conclude alike"
    );

    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    stored_under(&repo, &branch, session, &control, &any.this()).await?;
    stored_under(&repo, &branch, session, &any, &elsewhere).await?;

    let upgraded = branch.upgrade_rules().perform(session).await?;
    let mut reinstalled = upgraded.reinstalled.clone();
    reinstalled.sort_by_key(|pair| format!("{pair:?}"));
    let mut expected = vec![
        (any.this(), control.this()),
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
        rule_facts(&loaded, session, &control.this()).await?,
        installed(&repo, session, &control).await?,
        "the control reader, with every index, under its identity"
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
    let again = branch.upgrade_rules().perform(session).await?;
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
/// `control:`, under the entity it gave [`alike`] too. The body asserting
/// is the same with `assert!` for `deduce`, as for [`alike`].
const ALIKE_CONTROL_DEDUCTIVE_BEFORE: &str = "a26472756c65a2647768656e81a2657768657265a3622330a1613fa0622331a1613fa1646e616d65627e306474686973a1613fa1646e616d65647468697366617373657274a16477697468a2622330a262617367656e746974793a6374686563702f63622331a362617367656e746974793a62696ea167656e746974793a68636f6e74726f6c3a6374686563702f6366646564756365a16477697468a1627e30a262617367656e746974793a63746865656c6f672f7866666f726d617404";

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
            cause: None,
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

    /// The body `main` stored for this rule read in `control:`.
    fn before_in_control(&self) -> Vec<u8> {
        unhex(&match self {
            Alike::Deductive(_) => ALIKE_CONTROL_DEDUCTIVE_BEFORE.to_string(),
            Alike::Inductive(_) => ALIKE_CONTROL_DEDUCTIVE_BEFORE.replace(DEDUCE, ASSERT),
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
    /// rule concludes its `x`, the asserting rule writes it.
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
            Alike::Inductive(_) => written(repo, session, &this).await?.contains(&x),
        })
    }
}

/// A replica on `main` installed [`alike`] under the entity this release
/// gives it too, but with the body `main` wrote, with which the rule
/// fires. When `reinstall`, this release installs it again before
/// `upgrade_rules` runs, and the entity holds two bodies, with which the
/// rule fires. When `retract`, the rule is then retracted, which
/// withdraws every body stored for it, `main`'s too, and every index:
/// nothing is left under the entity.
///
/// `upgrade_rules` reads `main`'s body as an earlier spelling of the rule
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
            cause: None,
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
        rule.fires(&repo, &branch, session).await?,
        "the body main wrote is the rule this release reads"
    );

    if reinstall {
        rule.write(&branch, session, false).await?;
        let mut held = sources(&repo, session, &entity).await?;
        held.sort_by_key(|value| format!("{value:?}"));
        let mut both = vec![Value::Bytes(before.clone()), Value::Bytes(rule.encode())];
        both.sort_by_key(|value| format!("{value:?}"));
        assert_eq!(held, both, "installed again, the entity holds both bodies");
        assert!(
            rule.fires(&repo, &branch, session).await?,
            "beside each other, the rule fires"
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
    let upgraded = branch.upgrade_rules().perform(session).await?;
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
            vec![Value::Bytes(rule.encode())],
            "the upgrade leaves the one body this release writes"
        );
        assert!(
            rule.fires(&repo, &branch, session).await?,
            "and the rule fires"
        );
    }
    let branch = repo.branch("main").load().perform(session).await?;
    let again = branch.upgrade_rules().perform(session).await?;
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
            cause: None,
            cardinality: Some(Cardinality::Many),
        }
        .assert(&mut changes);
    }
    arrive(branch, session, changes).await?;
    branch.refresh(session).await?;
    Ok(())
}

/// `main` gave [`alike`] and the same rule reading `c` in `control:` one
/// entity, the identity this release gives [`alike`], and stored both
/// bodies there with the indexes the two share.
///
/// When `here` is false, the replica on `main` retracted the `control:`
/// reader, which took its body and the shared indexes: the entity holds
/// `alike`'s body alone. `upgrade_rules` reads it as the rule belonging
/// under the entity and installs it, so it fires.
///
/// When `here` is true, both arrive and `alike` is retracted on this
/// release: its body goes, and the `control:` reader's body stays, a body
/// of another rule, with the indexes it writes. `upgrade_rules` then moves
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
    let control = Alike::reading(inductive, Some("control:"))?;
    let entity = rule.this();
    let (before, before_in_control) = (rule.before(), rule.before_in_control());
    assert_eq!(rule.identity_of(&before)?, entity, "main's body of alike");
    assert_eq!(
        control.identity_of(&before_in_control)?,
        control.this(),
        "main's body of the control reader"
    );
    assert_ne!(control.this(), entity, "two rules here");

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
        facts.push((source.clone(), Value::Bytes(before_in_control.clone())));
        landed(&branch, session, &entity, facts).await?;
        rule.write(&branch, session, true).await?;
        let branch = repo.branch("main").load().perform(session).await?;
        let indexes: Vec<(String, Value)> = control
            .installed(&repo, session)
            .await?
            .into_iter()
            .filter(|(the, _)| *the != source)
            .collect();
        let mut expected = indexes;
        expected.push((source.clone(), Value::Bytes(before_in_control.clone())));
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
    let upgraded = branch.upgrade_rules().perform(session).await?;
    assert!(upgraded.undecodable.is_empty(), "{upgraded:?}");
    let branch = repo.branch("main").load().perform(session).await?;
    if here {
        assert_eq!(
            upgraded.reinstalled,
            vec![(entity.clone(), control.this())],
            "{upgraded:?}"
        );
        assert!(upgraded.rewritten.is_empty(), "{upgraded:?}");
        assert_eq!(
            rule_facts(&branch, session, &entity).await?,
            Vec::<(String, Value)>::new(),
            "nothing is left under the retracted rule's entity"
        );
        assert_eq!(
            rule_facts(&branch, session, &control.this()).await?,
            control.installed(&repo, session).await?,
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
    let again = branch.upgrade_rules().perform(session).await?;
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
    let upgraded = branch.upgrade_rules().perform(session).await?;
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
    let again = branch.upgrade_rules().perform(session).await?;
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

/// `main` stored the rule reading `c` in `control:` under the entity this
/// release gives [`alike`], its body with the indexes this release writes
/// for it. On this release, before `upgrade_rules` runs, the rule is
/// retracted: its body is found under that entity through the index of
/// what it concludes, and withdrawn with every index there, so nothing
/// is left for the upgrade to install again, under either entity.
async fn retracted_before_the_upgrade_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    inductive: bool,
) -> Result<()> {
    let elsewhere = Alike::new(inductive)?.this();
    let rule = Alike::reading(inductive, Some("control:"))?;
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
    facts.push((source, Value::Bytes(rule.before_in_control())));
    landed(&branch, session, &elsewhere, facts).await?;

    rule.write(&branch, session, true).await?;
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

    let upgraded = branch.upgrade_rules().perform(session).await?;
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

/// How one body of [`alike`] is retracted, the entity holding two.
#[derive(Debug, Clone, Copy)]
enum Withdrawal {
    /// A statement retracts the body `main` wrote.
    Statement,
    /// A `retract!` rule retracts the body this release writes.
    Firing,
    /// A `retract!` rule retracts every body stored under the entity.
    FiringOnEvery,
}

/// A `retract!` rule withdrawing `dialog.rule/source` of the entity a
/// command names: the bytes the command names too, or, when `every`,
/// every body stored there.
fn retracting_bodies(every: bool) -> Result<InductiveRule> {
    let var = |name: &str| serde_json::json!({ "?": { "name": name } });
    let body = serde_json::json!({
        "the": "dialog.rule/source", "as": "bytes:", "cardinality": "many"
    });
    let when = if every {
        serde_json::json!([{
            "assert": { "with": { "target": { "the": "kill/target" } } },
            "where": { "this": var("cmd"), "target": var("this") }
        }, {
            "assert": { "with": { "body": body } },
            "where": { "this": var("this"), "body": var("body") }
        }])
    } else {
        serde_json::json!([{
            "assert": { "with": {
                "target": { "the": "kill/target" },
                "bytes": { "the": "kill/bytes", "as": "bytes:" }
            } },
            "where": { "this": var("cmd"), "target": var("this"), "bytes": var("body") }
        }])
    };
    let rule: InductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
        "retract!": { "with": { "body": body } },
        "when": when
    }))?;
    Ok(rule.compile()?)
}

/// The entity this release gives [`alike`] holds two of its bodies,
/// `main`'s and this release's, with its indexes, and the rule fires.
/// One body is retracted by a statement or by a rule's firing: each body
/// stored for the rule is withdrawn, and with the last one every index
/// under the entity. Nothing is left, the rule derives nothing, and
/// `upgrade_rules` finds nothing to install again.
async fn withdrawn_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    inductive: bool,
    withdrawal: Withdrawal,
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

    let retracting = match withdrawal {
        Withdrawal::Statement => None,
        Withdrawal::Firing => Some(retracting_bodies(false)?),
        Withdrawal::FiringOnEvery => Some(retracting_bodies(true)?),
    };
    if let Some(retracting) = &retracting {
        branch
            .transaction()
            .assert(retracting)
            .commit()
            .publish()
            .perform(session)
            .await?;
    }
    let command: Entity = "cmd:withdraw".parse()?;
    let statement = |the: &str, of: &Entity, is: Value| -> Result<AttributeStatement> {
        Ok(AttributeStatement {
            the: relation(the)?,
            of: of.clone(),
            is,
            cause: None,
            cardinality: Some(Cardinality::Many),
        })
    };
    let transaction = match withdrawal {
        Withdrawal::Statement => branch.transaction().retract(statement(
            source_attr().as_str(),
            &entity,
            Value::Bytes(rule.before()),
        )?),
        Withdrawal::Firing | Withdrawal::FiringOnEvery => branch
            .transaction()
            .assert(statement(
                "kill/target",
                &command,
                Value::Entity(entity.clone()),
            )?)
            .assert(statement(
                "kill/bytes",
                &command,
                Value::Bytes(rule.encode()),
            )?),
    };
    transaction.commit().publish().perform(session).await?;

    let branch = repo.branch("main").load().perform(session).await?;
    assert_eq!(
        rule_facts(&branch, session, &entity).await?,
        Vec::<(String, Value)>::new(),
        "{withdrawal:?} withdraws every body of the rule and its indexes"
    );
    assert!(
        !rule.fires(&repo, &branch, session).await?,
        "the rule derives nothing"
    );
    let upgraded = branch.upgrade_rules().perform(session).await?;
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
        for withdrawal in [
            Withdrawal::Statement,
            Withdrawal::Firing,
            Withdrawal::FiringOnEvery,
        ] {
            let (session, peer) = test_session_with_peer().await;
            withdrawn_scenario(&session, &peer, inductive, withdrawal).await?;
        }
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
        for withdrawal in [
            Withdrawal::Statement,
            Withdrawal::Firing,
            Withdrawal::FiringOnEvery,
        ] {
            let root = tempfile::tempdir()?;
            let (session, peer) = filesystem_session_with_peer(root.path()).await?;
            withdrawn_scenario(&session, &peer, inductive, withdrawal).await?;
        }
    }
    Ok(())
}

/// What else a commit writes under [`alike`]'s entity beside the command
/// a `retract!` rule withdraws this release's body of [`alike`] on.
#[derive(Debug, Clone, Copy)]
enum Beside {
    /// A statement retracts bytes that are no rule.
    Junk,
    /// A statement retracts `main`'s body of the rule reading `c` in
    /// `control:`, which `main` stored under the same entity.
    Sibling,
    /// The commit retracts [`alike`] and installs it again.
    Reinstalled,
}

/// The entity this release gives [`alike`] holds `main`'s body of it and
/// this release's, with its indexes, and, for [`Beside::Sibling`],
/// `main`'s body of the rule reading `c` in `control:`. One commit, on the
/// branch or through a stack when `stacked`, writes `beside` there and a
/// command on which a `retract!` rule retracts this release's body of
/// [`alike`]. The commit's own writes withdraw no rule there, so the
/// firing's retraction is what withdraws [`alike`]: every body of it and
/// every index go, the rule derives nothing, and `upgrade_rules` finds
/// nothing to install again.
async fn withdrawn_beside_a_firing_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    inductive: bool,
    beside: Beside,
    stacked: bool,
) -> Result<()> {
    let rule = Alike::new(inductive)?;
    let sibling = Alike::reading(inductive, Some("control:"))?;
    let entity = rule.this();
    let source = source_attr().as_str().to_string();
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let mut bodies = vec![(source.clone(), Value::Bytes(rule.before()))];
    if let Beside::Sibling = beside {
        bodies.push((source.clone(), Value::Bytes(sibling.before_in_control())));
    }
    landed(&branch, session, &entity, bodies).await?;
    rule.write(&branch, session, false).await?;
    assert!(rule.fires(&repo, &branch, session).await?);
    let retracting = retracting_bodies(false)?;
    branch
        .transaction()
        .assert(&retracting)
        .commit()
        .publish()
        .perform(session)
        .await?;
    branch.refresh(session).await?;

    let command: Entity = "cmd:withdraw".parse()?;
    let statement = |the: &str, of: &Entity, is: Value| -> Result<AttributeStatement> {
        Ok(AttributeStatement {
            the: relation(the)?,
            of: of.clone(),
            is,
            cause: None,
            cardinality: Some(Cardinality::Many),
        })
    };
    let target = statement("kill/target", &command, Value::Entity(entity.clone()))?;
    let bytes = statement("kill/bytes", &command, Value::Bytes(rule.encode()))?;
    let junk = statement(&source, &entity, Value::Bytes(vec![1, 2, 3]))?;
    let sibling_body = statement(&source, &entity, Value::Bytes(sibling.before_in_control()))?;
    // One commit's writes, on a branch's transaction or a stack's.
    macro_rules! commit {
        ($transaction:expr) => {{
            let transaction = $transaction.assert(target).assert(bytes);
            let transaction = match beside {
                Beside::Junk => transaction.retract(junk),
                Beside::Sibling => transaction.retract(sibling_body),
                Beside::Reinstalled => match &rule {
                    Alike::Deductive(rule) => transaction.retract(rule).assert(rule),
                    Alike::Inductive(rule) => transaction.retract(rule).assert(rule),
                },
            };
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
    assert_eq!(
        rule_facts(&branch, session, &entity).await?,
        Vec::<(String, Value)>::new(),
        "{beside:?}, stacked {stacked}: the firing withdraws every body of the rule and its indexes"
    );
    assert!(
        !rule.fires(&repo, &branch, session).await?,
        "{beside:?}, stacked {stacked}: the rule derives nothing"
    );
    let upgraded = branch.upgrade_rules().perform(session).await?;
    assert_eq!(
        upgraded.revision, None,
        "{beside:?}, stacked {stacked}: the upgrade finds nothing: {upgraded:?}"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_withdraws_a_rule_a_firing_retracts_beside_other_writes_to_its_entity_on_a_volatile_branch()
-> Result<()> {
    for inductive in [false, true] {
        for beside in [Beside::Junk, Beside::Sibling, Beside::Reinstalled] {
            for stacked in [false, true] {
                let (session, peer) = test_session_with_peer().await;
                withdrawn_beside_a_firing_scenario(&session, &peer, inductive, beside, stacked)
                    .await?;
            }
        }
    }
    Ok(())
}

/// Native only: the filesystem provider is the native one. The web run
/// of `it_withdraws_a_rule_a_firing_retracts_beside_other_writes_to_its_entity_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_withdraws_a_rule_a_firing_retracts_beside_other_writes_to_its_entity_on_a_filesystem_branch()
-> Result<()> {
    for inductive in [false, true] {
        for beside in [Beside::Junk, Beside::Sibling, Beside::Reinstalled] {
            for stacked in [false, true] {
                let root = tempfile::tempdir()?;
                let (session, peer) = filesystem_session_with_peer(root.path()).await?;
                withdrawn_beside_a_firing_scenario(&session, &peer, inductive, beside, stacked)
                    .await?;
            }
        }
    }
    Ok(())
}

/// The entity this release gives [`alike`] holds `main`'s body of it and
/// `main`'s body of the rule reading `c` in `control:`, with the indexes
/// the two share. One commit, on the branch or through a stack when
/// `stacked`, retracts [`alike`], asserts a note on the entity, and
/// retracts the `control:` reader's body: by a statement, or, when
/// `by_firing`, by a command on which a `retract!` rule retracts it. The
/// retraction of [`alike`] keeps the indexes the `control:` reader's body
/// still writes, and that body's retraction then withdraws them, by a
/// statement or by the firing alike: nothing of either rule is left under
/// the entity, the note and the command stay, neither rule derives
/// anything, and `upgrade_rules` finds nothing to install again.
async fn sibling_withdrawn_after_the_rule_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    inductive: bool,
    by_firing: bool,
    stacked: bool,
) -> Result<()> {
    let rule = Alike::new(inductive)?;
    let control = Alike::reading(inductive, Some("control:"))?;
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
    facts.push((source.clone(), Value::Bytes(rule.before_in_control())));
    landed(&branch, session, &entity, facts).await?;
    let retracting = retracting_bodies(false)?;
    branch
        .transaction()
        .assert(&retracting)
        .commit()
        .publish()
        .perform(session)
        .await?;
    branch.refresh(session).await?;

    let command: Entity = "cmd:withdraw".parse()?;
    let statement = |the: &str, of: &Entity, is: Value| -> Result<AttributeStatement> {
        Ok(AttributeStatement {
            the: relation(the)?,
            of: of.clone(),
            is,
            cause: None,
            cardinality: Some(Cardinality::Many),
        })
    };
    let note = Value::String("kept".into());
    let target = Value::Entity(entity.clone());
    let killed = Value::Bytes(rule.before_in_control());
    let noted = statement("note/label", &entity, note.clone())?;
    let by_target = statement("kill/target", &command, target.clone())?;
    let by_bytes = statement("kill/bytes", &command, killed.clone())?;
    let sibling_body = statement(&source, &entity, killed.clone())?;
    // One commit's writes, on a branch's transaction or a stack's.
    macro_rules! commit {
        ($transaction:expr) => {{
            let transaction = match &rule {
                Alike::Deductive(rule) => $transaction.retract(rule),
                Alike::Inductive(rule) => $transaction.retract(rule),
            };
            let transaction = transaction.assert(noted);
            let transaction = if by_firing {
                transaction.assert(by_target).assert(by_bytes)
            } else {
                transaction.retract(sibling_body)
            };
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
    let case = format!("by firing {by_firing}, stacked {stacked}");
    assert_eq!(
        held(&entity).await?,
        vec![("note/label".to_string(), note)],
        "{case}: no body and no index is left under the entity, and the note stays"
    );
    let mut written = vec![
        ("kill/bytes".to_string(), killed),
        ("kill/target".to_string(), target),
    ];
    written.sort_by_key(|fact| format!("{fact:?}"));
    assert_eq!(
        held(&command).await?,
        if by_firing { written } else { Vec::new() },
        "{case}: the command stays"
    );
    assert!(
        !rule.fires(&repo, &branch, session).await?,
        "{case}: the retracted rule derives nothing"
    );
    assert!(
        !control.fires(&repo, &branch, session).await?,
        "{case}: the control: reader derives nothing"
    );
    let upgraded = branch.upgrade_rules().perform(session).await?;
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
        for by_firing in [false, true] {
            for stacked in [false, true] {
                let (session, peer) = test_session_with_peer().await;
                sibling_withdrawn_after_the_rule_scenario(
                    &session, &peer, inductive, by_firing, stacked,
                )
                .await?;
            }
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
        for by_firing in [false, true] {
            for stacked in [false, true] {
                let root = tempfile::tempdir()?;
                let (session, peer) = filesystem_session_with_peer(root.path()).await?;
                sibling_withdrawn_after_the_rule_scenario(
                    &session, &peer, inductive, by_firing, stacked,
                )
                .await?;
            }
        }
    }
    Ok(())
}

/// A known limit, pinned as it is. `main` stored the rule reading `c` in
/// `control:` under another entity than its identity here, and only its
/// body arrived, without the indexes stored beside it (a sync cut short).
/// Retracting the rule on this release before `upgrade_rules` runs finds
/// no body: a retraction looks for an earlier body under the rule's
/// entity and under each entity indexed as concluding what it concludes,
/// and this one is indexed nowhere. The body stays, and the upgrade
/// installs the retracted rule again under its identity, with every
/// index. Running `upgrade_rules` before retracting avoids it.
async fn body_without_indexes_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    inductive: bool,
) -> Result<()> {
    let rule = Alike::reading(inductive, Some("control:"))?;
    let elsewhere: Entity = FIRST.parse()?;
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    landed(
        &branch,
        session,
        &elsewhere,
        vec![(
            source_attr().as_str().to_string(),
            Value::Bytes(rule.encode()),
        )],
    )
    .await?;

    rule.write(&branch, session, true).await?;
    let branch = repo.branch("main").load().perform(session).await?;
    assert_eq!(
        sources(&repo, session, &elsewhere).await?,
        vec![Value::Bytes(rule.encode())],
        "the body indexed nowhere is not found, and stays"
    );
    let upgraded = branch.upgrade_rules().perform(session).await?;
    assert_eq!(
        upgraded.reinstalled,
        vec![(elsewhere.clone(), rule.this())],
        "the upgrade installs the retracted rule again: {upgraded:?}"
    );
    let branch = repo.branch("main").load().perform(session).await?;
    assert_eq!(
        rule_facts(&branch, session, &rule.this()).await?,
        rule.installed(&repo, session).await?,
        "installed as an install writes it, with every index"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_installs_again_a_moved_rule_retracted_before_its_indexes_arrive_on_a_volatile_branch()
-> Result<()> {
    for inductive in [false, true] {
        let (session, peer) = test_session_with_peer().await;
        body_without_indexes_scenario(&session, &peer, inductive).await?;
    }
    Ok(())
}

/// Native only: the filesystem provider is the native one. The web run
/// of `it_installs_again_a_moved_rule_retracted_before_its_indexes_arrive_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_installs_again_a_moved_rule_retracted_before_its_indexes_arrive_on_a_filesystem_branch()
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

/// A stack's own layer holds [`alike`] as this release installs it, and,
/// when `main_body`, the body `main` wrote beside it, and the rule
/// derives for the stack's query. Retracting the rule in the layer
/// retracts the body this release writes and every index, and the rule
/// derives nothing. `main`'s body is left in the layer, inert without
/// an index: a commit withdraws other bodies of a rule only from the
/// primary, where rules are stored and `upgrade_rules` reads them, and
/// no upgrade reads a layer.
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
    for (the, is) in facts {
        changes.associate_in(
            session_layer(),
            relation(&the)?.into(),
            entity.clone(),
            is,
            dialog_corpus::Cardinality::Many,
        );
    }
    stack
        .transaction()
        .integrate(changes)
        .commit()
        .publish()
        .perform(session)
        .await?;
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
    let expected = if main_body {
        vec![Value::Bytes(rule.before())]
    } else {
        vec![]
    };
    assert_eq!(left, expected, "what the layer holds of the rule");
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
