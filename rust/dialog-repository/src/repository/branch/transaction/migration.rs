//! What a replica that ran the previous release holds, read, upgraded
//! and written by this one.
//!
//! Every test here replays facts captured from `main` at `120fba8`
//! (`fixtures/main-120fba8.json`, produced as `fixtures/README.md`
//! says), so it tests the bytes and identities a real replica holds,
//! not this release's encoding of the same rules.
//!
//! A rule the previous release stored sits under the hash of its bytes
//! and is inert here until [`Branch::upgrade_rules`] re-installs it
//! under its identity. Every attribute and concept identity changed
//! too; the upgrade moves the transient markers keyed by the old ones,
//! and [`dialog_query::migration`] reproduces the old identities for
//! an application moving its own.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use crate::helpers::{arrive, test_repo};
use crate::{Branch, Transient};
use anyhow::Result;
use dialog_corpus::{Entity, Relation as CorpusRelation, Selector, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_query::attribute::Relation;
use dialog_query::query::Output as _;
use dialog_query::rule::statement::{RuleFact, index_attrs};
use dialog_query::rule::{DeductiveRule, InductiveRule};
use dialog_query::types::Any;
use dialog_query::{
    AttributeDescriptor, AttributeStatement, Cardinality, ConceptConclusion, ConceptDescriptor,
    ConceptQuery, Parameters, Term, Type,
};
use dialog_storage::provider::storage::VolatileSpace;
use futures_util::StreamExt as _;
use serde_json::{Value as Json, json};

type Operator = dialog_peer::Peer<VolatileSpace, dialog_peer::Session>;

fn fixture() -> Json {
    serde_json::from_str(include_str!("fixtures/main-120fba8.json")).expect("the fixture parses")
}

fn unhex(text: &str) -> Vec<u8> {
    (0..text.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&text[at..at + 2], 16).expect("hex"))
        .collect()
}

fn value(json: &Json) -> Value {
    if let Some(bytes) = json.get("bytes").and_then(Json::as_str) {
        return Value::Bytes(unhex(bytes));
    }
    if let Some(entity) = json.get("entity").and_then(Json::as_str) {
        return Value::Entity(entity.parse().expect("an entity"));
    }
    panic!("not a captured value: {json}")
}

/// A fact as a statement this release writes as stored, under `all`.
fn statement(the: &str, of: &Entity, is: Value) -> AttributeStatement {
    AttributeStatement {
        the: Relation::from(the.parse::<CorpusRelation>().expect("an attribute")),
        of: of.clone(),
        is,
        cardinality: Some(Cardinality::Many),
    }
}

/// The facts `main` wrote to install the rule named `name`.
fn installed_by_main(name: &str) -> Vec<AttributeStatement> {
    fixture()["rules"][name]["facts"]
        .as_array()
        .expect("captured facts")
        .iter()
        .map(|fact| {
            statement(
                fact["the"].as_str().expect("an attribute"),
                &fact["of"]
                    .as_str()
                    .expect("an entity")
                    .parse()
                    .expect("an entity"),
                value(&fact["is"]),
            )
        })
        .collect()
}

/// The body `main` stored for the rule named `name`.
fn source_from_main(name: &str) -> Vec<u8> {
    fixture()["rules"][name]["facts"]
        .as_array()
        .expect("captured facts")
        .iter()
        .find(|fact| fact["the"] == "dialog.rule/source")
        .map(|fact| match value(&fact["is"]) {
            Value::Bytes(bytes) => bytes,
            other => panic!("a source is bytes, not {other:?}"),
        })
        .expect("a source fact")
}

/// Land `facts`, rule facts an earlier release or another writer
/// stored, as they arrive from elsewhere: a rule body this release does
/// not read as it stands is not refused when it arrives, only when a
/// commit here writes it.
async fn install(
    branch: &Branch,
    operator: &Operator,
    facts: Vec<AttributeStatement>,
) -> Result<()> {
    use dialog_corpus::{Changes, Statement as _};
    let mut changes = Changes::new();
    for fact in facts {
        fact.assert(&mut changes);
    }
    arrive(branch, operator, changes).await?;
    branch.refresh(operator).await?;
    Ok(())
}

/// Run the rule upgrade, then reopen the branch at its new head.
async fn upgrade(branch: &Branch, operator: &Operator) -> Result<crate::RulesUpgraded> {
    let upgraded = branch.upgrade_rules().perform(operator).await?;
    branch.refresh(operator).await?;
    Ok(upgraded)
}

/// The entity `main` stored the rule named `name` under.
fn stored_by_main(name: &str) -> Entity {
    fixture()["rules"][name]["entity"]
        .as_str()
        .expect("captured")
        .parse()
        .expect("an entity")
}

async fn commit(branch: &Branch, operator: &Operator, fact: AttributeStatement) -> Result<()> {
    branch
        .transaction()
        .assert(fact)
        .commit()
        .publish()
        .perform(operator)
        .await?;
    branch.refresh(operator).await?;
    Ok(())
}

/// The stored values of `the` for `of`, sorted by their debug spelling.
async fn stored(
    branch: &Branch,
    operator: &Operator,
    the: &str,
    of: &Entity,
) -> Result<Vec<Value>> {
    let selector = Selector::new().the(the.parse()?).of(of.clone());
    let stream = branch.claims().select(selector).perform(operator).await?;
    let mut values: Vec<Value> = stream
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .map(|item| item.and_then(|view| view.to_owned()))
        .collect::<Result<Vec<_>, _>>()?
        .into_iter()
        .map(|fact| fact.is)
        .collect();
    values.sort_by_key(|value| format!("{value:?}"));
    Ok(values)
}

/// `org/salary` of `of` read under `cardinality`, stored and derived,
/// sorted.
async fn salary(
    branch: &Branch,
    operator: &Operator,
    of: &Entity,
    cardinality: &str,
) -> Result<Vec<u64>> {
    let predicate: ConceptDescriptor = serde_json::from_value(json!({ "with": {
        "salary": { "the": "org/salary", "as": "natural:", "cardinality": cardinality }
    }}))?;
    let mut terms = Parameters::new();
    terms.insert("this".to_string(), Term::<Any>::constant(of.clone()));
    terms.insert("salary".to_string(), Term::<Any>::var("salary"));
    let rows: Vec<ConceptConclusion> = branch
        .select(ConceptQuery { predicate, terms })
        .perform(operator)
        .try_vec()
        .await?;
    let mut read: Vec<u64> = rows
        .iter()
        .map(|row| row.get::<u64>("salary"))
        .collect::<Result<_, _>>()?;
    read.sort();
    Ok(read)
}

fn unsigned(the: &str, of: &Entity, value: u32, policy: Cardinality) -> AttributeStatement {
    AttributeStatement {
        cardinality: Some(policy),
        ..statement(the, of, Value::UnsignedInt(value.into()))
    }
}

/// `main`'s `org/salary := org/bonus`, installed as `main` installed
/// it, derives nothing here: no read pays to find a rule under the hash
/// of its bytes. The upgrade re-installs it under its identity, and it
/// derives alice's salary from her bonus.
#[dialog_common::test]
async fn a_rule_the_previous_release_installed_derives_once_upgraded() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let alice: Entity = "id:alice".parse()?;
    install(&branch, &operator, installed_by_main("salary_from_bonus")).await?;
    commit(
        &branch,
        &operator,
        unsigned("org/bonus", &alice, 500, Cardinality::Many),
    )
    .await?;
    assert_eq!(
        salary(&branch, &operator, &alice, "many").await?,
        Vec::<u64>::new(),
        "inert before the upgrade"
    );
    let upgraded = upgrade(&branch, &operator).await?;
    assert_eq!(upgraded.reinstalled.len(), 1);
    assert_eq!(
        upgraded.reinstalled[0].0,
        stored_by_main("salary_from_bonus")
    );
    assert_eq!(salary(&branch, &operator, &alice, "many").await?, vec![500]);
    Ok(())
}

/// The upgrade is idempotent: a second run finds nothing to re-install
/// and commits nothing.
#[dialog_common::test]
async fn an_upgrade_runs_twice_as_once() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    install(&branch, &operator, installed_by_main("salary_from_bonus")).await?;
    install(&branch, &operator, installed_by_main("tagger")).await?;
    let first = upgrade(&branch, &operator).await?;
    assert_eq!(first.reinstalled.len(), 2);
    let head = branch.revision();
    let second = upgrade(&branch, &operator).await?;
    assert_eq!(second, crate::RulesUpgraded::default());
    assert_eq!(branch.revision(), head, "nothing committed");
    Ok(())
}

/// Two replicas holding `main`'s rule upgrade concurrently and then
/// sync. Each retracted the old entity's facts and asserted the rule
/// under its identity, which is the same on both: after the merge the
/// rule derives on both and the old entity holds no rule fact.
#[dialog_common::test]
async fn concurrent_upgrades_converge() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let alice: Entity = "id:alice".parse()?;
    let a = repo.branch("a").open().perform(&operator).await?;
    install(&a, &operator, installed_by_main("salary_from_bonus")).await?;
    commit(
        &a,
        &operator,
        unsigned("org/bonus", &alice, 500, Cardinality::Many),
    )
    .await?;
    let b = repo.branch("b").open().perform(&operator).await?;
    b.pull(crate::Download::MinimalRanges)
        .from(&a)
        .perform(&operator)
        .await?;
    b.refresh(&operator).await?;

    upgrade(&a, &operator).await?;
    upgrade(&b, &operator).await?;
    let mut quiesced = false;
    for _ in 0..4 {
        let pulled_a = a
            .pull(crate::Download::MinimalRanges)
            .from(&b)
            .perform(&operator)
            .await?;
        let pulled_b = b
            .pull(crate::Download::MinimalRanges)
            .from(&a)
            .perform(&operator)
            .await?;
        if pulled_a.is_none() && pulled_b.is_none() {
            quiesced = true;
            break;
        }
    }
    assert!(quiesced, "mutual pulls reach a fixed point");
    let old = stored_by_main("salary_from_bonus");
    for branch in [&a, &b] {
        branch.refresh(&operator).await?;
        assert_eq!(salary(branch, &operator, &alice, "many").await?, vec![500]);
        for the in [
            "dialog.rule/source",
            "dialog.rule/conclusion",
            "dialog.rule/reads",
        ] {
            assert!(
                stored(branch, &operator, the, &old).await?.is_empty(),
                "no {the} fact left under the entity main stored the rule as"
            );
        }
    }
    Ok(())
}

/// A replica still on the previous release writes the rule again under
/// the old entity after this one upgraded, and sync brings it in. It is
/// inert beside the upgraded rule, and the next upgrade re-installs it,
/// which leaves the rule as the first upgrade did.
#[dialog_common::test]
async fn a_rule_reintroduced_by_the_previous_release_is_inert_until_the_next_upgrade() -> Result<()>
{
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let alice: Entity = "id:alice".parse()?;
    install(&branch, &operator, installed_by_main("salary_from_bonus")).await?;
    upgrade(&branch, &operator).await?;
    install(&branch, &operator, installed_by_main("salary_from_bonus")).await?;
    commit(
        &branch,
        &operator,
        unsigned("org/bonus", &alice, 500, Cardinality::Many),
    )
    .await?;
    assert_eq!(
        salary(&branch, &operator, &alice, "many").await?,
        vec![500],
        "the upgraded rule derives; the reintroduced copy is inert"
    );
    let again = upgrade(&branch, &operator).await?;
    assert_eq!(again.reinstalled.len(), 1);
    assert!(
        stored(
            &branch,
            &operator,
            "dialog.rule/source",
            &stored_by_main("salary_from_bonus")
        )
        .await?
        .is_empty()
    );
    assert_eq!(salary(&branch, &operator, &alice, "many").await?, vec![500]);
    Ok(())
}

/// `main`'s inductive `derived/tag := doc/title`, installed as `main`
/// installed it, fires once upgraded.
#[dialog_common::test]
async fn a_rule_the_previous_release_installed_fires_at_commit_once_upgraded() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let doc: Entity = "doc:1".parse()?;
    install(&branch, &operator, installed_by_main("tagger")).await?;
    upgrade(&branch, &operator).await?;
    commit(
        &branch,
        &operator,
        statement("doc/title", &doc, Value::String("hello".into())),
    )
    .await?;
    assert_eq!(
        stored(&branch, &operator, "derived/tag", &doc).await?,
        vec![Value::String("hello".into())],
        "the rule main installed fires"
    );
    Ok(())
}

/// A rule this release installs reads a relation a rule the previous
/// release installed derives, once upgraded: `assert! derived/paid :=
/// s when org/salary(x) = s` over `main`'s `org/salary := org/bonus`.
/// A bonus landing derives a salary, and the inductive rule pays it.
#[dialog_common::test]
async fn a_rule_the_previous_release_installed_feeds_induction_once_upgraded() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let alice: Entity = "id:alice".parse()?;
    install(&branch, &operator, installed_by_main("salary_from_bonus")).await?;
    upgrade(&branch, &operator).await?;
    let paid: InductiveRule = serde_json::from_value(json!({
        "assert!": {
            "with": { "paid": { "the": "derived/paid", "as": "natural:" } }
        },
        "when": [{
            "assert": {
                "with": { "salary": { "the": "org/salary", "as": "natural:" } }
            },
            "where": {
                "this": { "?": { "name": "this" } },
                "salary": { "?": { "name": "paid" } }
            }
        }]
    }))?;
    branch
        .transaction()
        .assert(paid)
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    branch.refresh(&operator).await?;
    commit(
        &branch,
        &operator,
        unsigned("org/bonus", &alice, 500, Cardinality::Many),
    )
    .await?;
    assert_eq!(
        stored(&branch, &operator, "derived/paid", &alice).await?,
        vec![Value::UnsignedInt(500)],
        "the salary main's rule derives is paid"
    );
    Ok(())
}

/// "If the read elects a candidate a rule derives, nothing is
/// retracted." Alice's stored salary is 100, her bonus 500, and
/// `main`'s rule, upgraded, derives her salary from her bonus, so a
/// read elects the derived 500, which stands past the bonus it reads,
/// and a cardinality one write of 200 lands beside the stored 100
/// without retracting it, and is what a read returns after.
#[dialog_common::test]
async fn a_choosing_write_beside_an_upgraded_rule() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let alice: Entity = "id:alice".parse()?;
    install(&branch, &operator, installed_by_main("salary_from_bonus")).await?;
    upgrade(&branch, &operator).await?;
    commit(
        &branch,
        &operator,
        unsigned("org/salary", &alice, 100, Cardinality::Many),
    )
    .await?;
    commit(
        &branch,
        &operator,
        unsigned("org/bonus", &alice, 500, Cardinality::Many),
    )
    .await?;
    assert_eq!(salary(&branch, &operator, &alice, "one").await?, vec![500]);
    commit(
        &branch,
        &operator,
        unsigned("org/salary", &alice, 200, Cardinality::One),
    )
    .await?;
    assert_eq!(
        stored(&branch, &operator, "org/salary", &alice).await?,
        vec![Value::UnsignedInt(100), Value::UnsignedInt(200)],
        "the read elected the derived 500, so no stored claim is succeeded"
    );
    assert_eq!(salary(&branch, &operator, &alice, "one").await?, vec![200]);
    Ok(())
}

/// Retracting a rule uninstalls it. A writer holding `main`'s rule,
/// decoded from what `main` stored, retracts it once the branch is
/// upgraded: the retraction lands under the rule's identity, where the
/// upgrade put it.
#[dialog_common::test]
async fn retracting_an_upgraded_rule_uninstalls_it() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let alice: Entity = "id:alice".parse()?;
    install(&branch, &operator, installed_by_main("salary_from_bonus")).await?;
    upgrade(&branch, &operator).await?;
    commit(
        &branch,
        &operator,
        unsigned("org/bonus", &alice, 500, Cardinality::Many),
    )
    .await?;
    assert_eq!(salary(&branch, &operator, &alice, "many").await?, vec![500]);

    let rule = DeductiveRule::decode(&source_from_main("salary_from_bonus"))
        .map_err(anyhow::Error::msg)?;
    branch
        .transaction()
        .retract(&rule)
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    branch.refresh(&operator).await?;
    assert_eq!(
        salary(&branch, &operator, &alice, "many").await?,
        Vec::<u64>::new(),
        "the retracted rule derives nothing"
    );
    Ok(())
}

/// Withdraw every index fact stored on `of`, as an uninstall does.
async fn uninstall(branch: &Branch, operator: &Operator, of: &Entity) -> Result<()> {
    let mut transaction = branch.transaction();
    for the in index_attrs() {
        for is in stored(branch, operator, the.as_str(), of).await? {
            transaction = transaction.retract(RuleFact {
                the: the.clone(),
                of: of.clone(),
                is,
            });
        }
    }
    transaction.commit().publish().perform(operator).await?;
    branch.refresh(operator).await?;
    Ok(())
}

/// A rule the previous release stored and this one uninstalled stays out of
/// force through an upgrade: its body, which the upgrade would install again,
/// goes with its index facts. So does the copy beside a rule uninstalled under
/// its identity, which keeps its own body.
#[dialog_common::test]
async fn an_upgrade_installs_no_rule_uninstalled_before_it() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let name = "salary_from_bonus";
    let earlier = stored_by_main(name);
    let rule = DeductiveRule::decode(&source_from_main(name)).map_err(anyhow::Error::msg)?;
    for (at, moved) in [("alone", false), ("beside", true)] {
        let branch = repo.branch(at).open().perform(&operator).await?;
        install(&branch, &operator, installed_by_main(name)).await?;
        if moved {
            upgrade(&branch, &operator).await?;
            install(&branch, &operator, installed_by_main(name)).await?;
            uninstall(&branch, &operator, &rule.this()).await?;
            let body = stored(&branch, &operator, "dialog.rule/source", &rule.this()).await?;
            assert_eq!(body, vec![Value::Bytes(rule.encode())]);
        } else {
            uninstall(&branch, &operator, &earlier).await?;
        }
        let bodies = stored(&branch, &operator, "dialog.rule/source", &earlier).await?;
        assert!(bodies.is_empty(), "{at}");
        let upgraded = upgrade(&branch, &operator).await?;
        assert!(upgraded.reinstalled.is_empty(), "{at}");
        assert!(upgraded.rewritten.is_empty(), "{at}");
        let alice: Entity = "id:alice".parse()?;
        let bonus = unsigned("org/bonus", &alice, 500, Cardinality::Many);
        commit(&branch, &operator, bonus).await?;
        let read = salary(&branch, &operator, &alice, "many").await?;
        assert_eq!(read, Vec::<u64>::new(), "{at}");
    }
    Ok(())
}

/// The facts of `rule` as a release that stores no `dialog.rule/conclusion`
/// (#2358) writes them under `of`.
fn without_conclusion(rule: &DeductiveRule, of: &Entity) -> Vec<AttributeStatement> {
    use dialog_corpus::{Changes, Statement as _};
    let mut facts = Changes::new();
    rule.assert(&mut facts);
    let facts = facts.iter();
    let facts = facts.filter(|(_, the, _)| the.as_str() != "dialog.rule/conclusion");
    facts
        .map(|(_, the, change)| statement(the.as_str(), of, change.value().clone()))
        .collect()
}

/// A rule from a release that stores no `dialog.rule/conclusion` is a rule here
/// as any other: it answers where it is stored under its entity, moves there
/// where that release named it otherwise, and stays out of force once it is
/// uninstalled, wherever it was stored and whatever upgrade follows.
#[dialog_common::test]
async fn a_rule_stored_without_its_conclusion_is_as_any_other() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let name = "salary_from_bonus";
    let rule = DeductiveRule::decode(&source_from_main(name)).map_err(anyhow::Error::msg)?;
    let (own, elsewhere) = (rule.this(), stored_by_main(name));
    assert_ne!(own, elsewhere);
    let alice: Entity = "id:alice".parse()?;
    let body = "dialog.rule/source";
    for (at, places, uninstalled) in [
        ("own", vec![&own], &own),
        ("elsewhere", vec![&elsewhere], &elsewhere),
        ("both", vec![&own, &elsewhere], &own),
    ] {
        let branch = repo.branch(at).open().perform(&operator).await?;
        let bonus = unsigned("org/bonus", &alice, 500, Cardinality::Many);
        commit(&branch, &operator, bonus).await?;
        for place in &places {
            install(&branch, &operator, without_conclusion(&rule, place)).await?;
        }
        let read = salary(&branch, &operator, &alice, "many").await?;
        let answers = places.contains(&&own);
        assert_eq!(read, if answers { vec![500] } else { vec![] }, "{at}");

        // On a branch of its own, as the uninstall below is of the rule before.
        let moved = repo.branch(format!("{at}-moved")).open();
        let moved = moved.perform(&operator).await?;
        for place in &places {
            install(&moved, &operator, without_conclusion(&rule, place)).await?;
        }
        let bonus = unsigned("org/bonus", &alice, 500, Cardinality::Many);
        commit(&moved, &operator, bonus).await?;
        let upgraded = upgrade(&moved, &operator).await?;
        assert_eq!(upgraded.reinstalled.is_empty(), at == "own", "{at}");
        assert!(upgraded.uninstalled.is_empty(), "{at}");
        assert_eq!(salary(&moved, &operator, &alice, "many").await?, [500]);
        assert!(
            stored(&moved, &operator, body, &elsewhere)
                .await?
                .is_empty()
        );

        uninstall(&branch, &operator, uninstalled).await?;
        let left = stored(&branch, &operator, body, &elsewhere).await?;
        assert!(left.is_empty(), "{at}: {left:?}");
        for upgraded in [false, true] {
            if upgraded {
                let upgraded = upgrade(&branch, &operator).await?;
                assert!(upgraded.reinstalled.is_empty(), "{at}");
            }
            let read = salary(&branch, &operator, &alice, "many").await?;
            assert_eq!(read, Vec::<u64>::new(), "{at}, upgraded {upgraded}");
        }
    }

    // One in force elsewhere for the release that wrote it moves, and is not
    // taken for a copy an uninstall of the rule here could not find.
    let branch = repo.branch("later").open().perform(&operator).await?;
    install(&branch, &operator, without_conclusion(&rule, &own)).await?;
    uninstall(&branch, &operator, &own).await?;
    install(&branch, &operator, without_conclusion(&rule, &elsewhere)).await?;
    let upgraded = upgrade(&branch, &operator).await?;
    assert_eq!(upgraded.reinstalled.len(), 1);
    assert!(upgraded.uninstalled.is_empty());
    let bonus = unsigned("org/bonus", &alice, 500, Cardinality::Many);
    commit(&branch, &operator, bonus).await?;
    assert_eq!(salary(&branch, &operator, &alice, "many").await?, [500]);
    Ok(())
}

/// An uninstall holds whatever is stored beside the rule's own body, and takes
/// it: bytes that are no rule, and the body of another rule, which stays
/// installed where it belongs with every fact of it.
#[dialog_common::test]
async fn an_uninstall_takes_what_is_beside_a_rule_and_leaves_other_rules() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let name = "salary_from_bonus";
    let rule = DeductiveRule::decode(&source_from_main(name)).map_err(anyhow::Error::msg)?;
    let own = Value::Bytes(rule.encode());
    let mut spelled = serde_json::to_value(&rule)?.to_string();
    spelled = spelled.replace("org/bonus", "org/award");
    let other: DeductiveRule = serde_json::from_str(&spelled)?;
    assert_ne!(other.this(), rule.this());
    let copied = Value::Bytes(other.encode());
    for (at, beside) in [
        ("bytes", Value::Bytes(b"no rule".to_vec())),
        ("another", copied),
    ] {
        let branch = repo.branch(at).open().perform(&operator).await?;
        for rule in [&rule, &other] {
            let installs = branch.transaction().assert(rule);
            installs.commit().publish().perform(&operator).await?;
        }
        branch.refresh(&operator).await?;
        let stray = statement("dialog.rule/source", &rule.this(), beside.clone());
        install(&branch, &operator, vec![stray]).await?;
        let bodies = stored(&branch, &operator, "dialog.rule/source", &rule.this()).await?;
        assert_eq!(bodies.len(), 2, "{at}");
        let mut held = Vec::new();
        for the in index_attrs() {
            held.push(stored(&branch, &operator, the.as_str(), &other.this()).await?);
        }

        uninstall(&branch, &operator, &rule.this()).await?;
        let bodies = stored(&branch, &operator, "dialog.rule/source", &rule.this()).await?;
        assert_eq!(bodies, vec![own.clone()], "{at}");
        let mut left = Vec::new();
        for the in index_attrs() {
            let of = stored(&branch, &operator, the.as_str(), &rule.this()).await?;
            assert!(of.is_empty(), "{at}: {the}");
            left.push(stored(&branch, &operator, the.as_str(), &other.this()).await?);
        }
        assert_eq!(left, held, "{at}");
        let alice: Entity = "id:alice".parse()?;
        for (relation, pays) in [("org/bonus", vec![]), ("org/award", vec![700])] {
            let paid = unsigned(relation, &alice, 700, Cardinality::Many);
            commit(&branch, &operator, paid).await?;
            let read = salary(&branch, &operator, &alice, "many").await?;
            assert_eq!(read, pays, "{at}: {relation}");
        }
    }
    Ok(())
}

/// A commit that takes one of a rule's index facts and leaves others, as to
/// clear one a peer wrote, uninstalls nothing: the body the previous release
/// stored stays, and the upgrade installs it.
#[dialog_common::test]
async fn a_rule_that_loses_one_index_fact_of_two_is_not_uninstalled() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let name = "salary_from_bonus";
    let earlier = stored_by_main(name);
    let beside = Value::Entity("concept:peer".parse()?);
    let mut facts = installed_by_main(name);
    facts.push(statement(
        "dialog.rule/conclusion",
        &earlier,
        beside.clone(),
    ));
    install(&branch, &operator, facts).await?;
    let clears = branch.transaction().retract(RuleFact {
        the: "dialog.rule/conclusion".parse()?,
        of: earlier.clone(),
        is: beside,
    });
    clears.commit().publish().perform(&operator).await?;
    branch.refresh(&operator).await?;
    for the in ["dialog.rule/conclusion", "dialog.rule/source"] {
        let left = stored(&branch, &operator, the, &earlier).await?;
        assert_eq!(left.len(), 1, "{the}");
    }
    assert_eq!(upgrade(&branch, &operator).await?.reinstalled.len(), 1);
    let alice: Entity = "id:alice".parse()?;
    let bonus = unsigned("org/bonus", &alice, 500, Cardinality::Many);
    commit(&branch, &operator, bonus).await?;
    assert_eq!(salary(&branch, &operator, &alice, "many").await?, [500]);
    Ok(())
}

/// A concept `main` marked transient stays transient once upgraded:
/// `main` keyed the marker by the concept's earlier identity, and the
/// upgrade moves it to the identity of the concept the rule concludes.
#[dialog_common::test]
async fn a_concept_the_previous_release_marked_transient_stays_transient_once_upgraded()
-> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let stage: Entity = fixture()["concepts"]["{target: cmd.stage/target Entity}"]
        .as_str()
        .expect("a captured concept")
        .parse()?;
    let rule = |from: &str, to: &str| -> Result<InductiveRule> {
        Ok(serde_json::from_value(json!({
            "assert!": { "with": { "target": { "the": to, "as": "entity:" } } },
            "when": [{
                "assert": { "with": { "target": { "the": from, "as": "entity:" } } },
                "where": {
                    "this": { "?": { "name": "this" } },
                    "target": { "?": { "name": "target" } }
                }
            }]
        }))?)
    };
    branch
        .transaction()
        .assert(Transient(stage.clone()))
        .assert(rule("cmd.start/target", "cmd.stage/target")?)
        .assert(rule("cmd.stage/target", "result/target")?)
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    branch.refresh(&operator).await?;
    let upgraded = upgrade(&branch, &operator).await?;
    assert_eq!(upgraded.remarked.len(), 1, "the marker moved once");
    assert_eq!(upgraded.remarked[0].0, stage);

    let command: Entity = "cmd:start".parse()?;
    let target: Entity = "doc:1".parse()?;
    branch
        .transaction()
        .dispatch(
            dialog_query::the!("cmd.start/target")
                .of(command.clone())
                .is(target.clone()),
        )
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    branch.refresh(&operator).await?;
    assert_eq!(
        stored(&branch, &operator, "result/target", &command).await?,
        vec![Value::Entity(target)],
        "the cascade lands its durable head"
    );
    assert!(
        stored(&branch, &operator, "cmd.stage/target", &command)
            .await?
            .is_empty(),
        "the transient intermediate never reaches the branch"
    );
    Ok(())
}

/// The identities the previous release gave an attribute and a concept
/// are reproduced exactly, so a migration finds what it keyed by them:
/// the transient markers the upgrade moves, and an application's own
/// references. The current identities differ.
#[dialog_common::test]
fn the_previous_release_identities_are_reproduced_for_migration() -> Result<()> {
    use dialog_query::migration::{attribute_uri_v0, concept_identity_v0};

    let fixture = fixture();
    let salary = AttributeDescriptor::new(
        "org/salary".parse()?,
        "",
        Cardinality::One,
        Some(Type::UnsignedInt),
    );
    let tag = AttributeDescriptor::new(
        "org/tag".parse()?,
        "",
        Cardinality::Many,
        Some(Type::String),
    );
    let concept =
        ConceptDescriptor::try_from(vec![("salary", salary.clone()), ("tag", tag.clone())])?;
    let captured = |section: &str, key: &str| -> String {
        fixture[section][key]
            .as_str()
            .expect("captured")
            .to_string()
    };
    let earlier = (
        captured("attributes", "org/salary one UnsignedInteger"),
        captured("attributes", "org/tag many Text"),
        captured(
            "concepts",
            "{salary: org/salary one UnsignedInteger, tag: org/tag many Text}",
        ),
    );
    assert_eq!(
        (
            attribute_uri_v0(&salary),
            attribute_uri_v0(&tag),
            concept_identity_v0(&concept).to_string()
        ),
        earlier
    );
    assert_ne!(salary.to_uri(), earlier.0, "the current identity differs");
    assert_ne!(concept.this().to_string(), earlier.2);
    Ok(())
}

/// "Bytes stored under any other entity stay inert." This release's
/// `org/salary := org/bonus`, with every fact an install writes, under
/// an entity that is not its identity, derives nothing on the query
/// path, as on the commit path.
#[dialog_common::test]
async fn rule_facts_under_an_entity_that_is_not_their_address_derive_nothing() -> Result<()> {
    use dialog_corpus::Changes;
    use dialog_query::Statement as _;

    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let alice: Entity = "id:alice".parse()?;
    let rule = DeductiveRule::decode(&source_from_main("salary_from_bonus"))
        .map_err(anyhow::Error::msg)?;
    let forged: Entity = "rule:forged".parse()?;
    let mut changes = Changes::new();
    (&rule).assert(&mut changes);
    let facts: Vec<AttributeStatement> = changes
        .iter()
        .filter_map(|(_, the, change)| {
            let value = change.asserted()?;
            Some(statement(the.as_str(), &forged, value.clone()))
        })
        .collect();
    install(&branch, &operator, facts).await?;
    commit(
        &branch,
        &operator,
        unsigned("org/bonus", &alice, 500, Cardinality::Many),
    )
    .await?;
    assert_eq!(
        salary(&branch, &operator, &alice, "many").await?,
        Vec::<u64>::new(),
        "a rule under an entity its body does not hash to derives nothing"
    );
    Ok(())
}

/// The upgrade leaves every rule body in the current format: `main`'s
/// body, re-keyed, is stored as the one body this release writes for
/// the rule, which holds its canonical spelling.
#[dialog_common::test]
async fn an_upgraded_rule_is_stored_in_the_current_format() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    install(&branch, &operator, installed_by_main("salary_from_bonus")).await?;
    let upgraded = upgrade(&branch, &operator).await?;
    let identity = upgraded.reinstalled[0].1.clone();

    let main = DeductiveRule::decode(&source_from_main("salary_from_bonus"))
        .map_err(anyhow::Error::msg)?;
    assert_eq!(
        stored(&branch, &operator, "dialog.rule/source", &identity).await?,
        vec![Value::Bytes(main.encode())],
        "one body, in the current format"
    );
    assert_ne!(
        main.encode(),
        source_from_main("salary_from_bonus"),
        "main's body is in an earlier format"
    );
    Ok(())
}

/// A body stored under its identity in format 2, as the release before
/// this one wrote it with the author's spelling, is rewritten in the
/// current format by the upgrade and still derives. A second run finds
/// nothing.
#[dialog_common::test]
async fn a_body_in_an_earlier_format_is_rewritten() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let alice: Entity = "id:alice".parse()?;
    let rule = DeductiveRule::decode(&source_from_main("salary_from_bonus"))
        .map_err(anyhow::Error::msg)?;
    let identity = rule.this();
    // Format 2 wrote the authored descriptor in the dag-cbor envelope.
    let format2 = serde_ipld_dagcbor::to_vec(&json!({
        "format": 2,
        "rule": serde_json::to_value(rule.descriptor())?,
    }))?;
    branch
        .transaction()
        .assert(&rule)
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    branch.refresh(&operator).await?;
    // The body rewritten in format 2, as the earlier release's engine
    // wrote it: no application writes a rule's storage (R39).
    let body = |is: Value| RuleFact {
        the: "dialog.rule/source".parse().expect("an attribute"),
        of: identity.clone(),
        is,
    };
    branch
        .transaction()
        .retract(body(Value::Bytes(rule.encode())))
        .assert(body(Value::Bytes(format2.clone())))
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    branch.refresh(&operator).await?;
    assert_eq!(
        stored(&branch, &operator, "dialog.rule/source", &identity).await?,
        vec![Value::Bytes(format2)]
    );

    let upgraded = upgrade(&branch, &operator).await?;
    assert_eq!(upgraded.rewritten, vec![identity.clone()]);
    assert!(upgraded.reinstalled.is_empty());
    assert_eq!(
        stored(&branch, &operator, "dialog.rule/source", &identity).await?,
        vec![Value::Bytes(rule.encode())],
        "the format 2 body is gone and the current one is stored"
    );
    commit(
        &branch,
        &operator,
        unsigned("org/bonus", &alice, 500, Cardinality::Many),
    )
    .await?;
    assert_eq!(salary(&branch, &operator, &alice, "many").await?, vec![500]);
    assert_eq!(
        upgrade(&branch, &operator).await?,
        crate::RulesUpgraded::default()
    );
    Ok(())
}

/// Installing another spelling of an installed rule stores no second
/// body, and retracting either spelling leaves nothing under the rule's
/// identity.
#[dialog_common::test]
async fn a_respelled_rule_shares_its_body() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let spelled = |local: &str| -> Result<DeductiveRule> {
        Ok(serde_json::from_value(json!({
            "deduce": { "with": { "salary": { "the": "org/salary", "as": "natural:" } } },
            "when": [{
                "assert": { "with": { "bonus": { "the": "org/bonus", "as": "natural:" } } },
                "where": {
                    "this": { "?": { "name": "this" } },
                    "bonus": { "?": { "name": local } }
                }
            }, {
                "assert": "==",
                "where": {
                    "this": { "?": { "name": local } },
                    "is": { "?": { "name": "salary" } }
                }
            }]
        }))?)
    };
    let (first, second) = (spelled("b")?, spelled("bonus")?);
    let identity = first.this();
    assert_eq!(second.this(), identity);
    for rule in [&first, &second] {
        branch
            .transaction()
            .assert(rule)
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;
    }
    assert_eq!(
        stored(&branch, &operator, "dialog.rule/source", &identity).await?,
        vec![Value::Bytes(first.encode())],
        "one body for both spellings"
    );
    branch
        .transaction()
        .retract(&first)
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    branch.refresh(&operator).await?;
    for the in [
        "dialog.rule/source",
        "dialog.rule/conclusion",
        "dialog.rule/reads",
        "dialog.rule/derives",
    ] {
        assert!(
            stored(&branch, &operator, the, &identity).await?.is_empty(),
            "no {the} left"
        );
    }
    Ok(())
}

mod convergence;
