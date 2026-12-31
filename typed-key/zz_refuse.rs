#![allow(unused_imports)]
use dialog_repository::helpers::arrive;
use dialog_repository::RepositoryExt as _;
use dialog_repository::{Branch, CommitError, RuleError};
use anyhow::Result;
use dialog_corpus::{Cardinality, Changes, Entity, Selector, Statement as _, Update as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, Session};
use dialog_query::concept::query::ConceptQuery;
use dialog_query::query::Output as _;
use dialog_query::rule::body::TERMS_FORMAT;
use dialog_query::rule::{DeduceDescriptor, DeductiveRuleDescriptor, InduceDescriptor};
use dialog_query::{ConceptDescriptor, DeductiveRule, Parameters, Term};
use dialog_storage::provider::storage::VolatileSpace;
use futures_util::StreamExt as _;
use serde_json::{Value as Json, json};

type Operator = Peer<VolatileSpace, Session>;
async fn branch() -> Result<(Operator, Branch)> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = dialog_identity::SpaceHandle { peer: profile.did(), name: dialog_peer::helpers::unique_name("repo") }.open().perform(&operator).await?;
    let branch = repo.branch("main").open().perform(&operator).await?;
    branch
        .transaction()
        .assert(
            dialog_query::the!("doc/label")
                .of("doc:1".parse::<Entity>()?)
                .is("draft".to_string()),
        )
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    branch.refresh(&operator).await?;
    Ok((operator, branch))
}
async fn write(
    branch: &Branch,
    operator: &Operator,
    rule: &Entity,
    bytes: Vec<u8>,
) -> Result<(), CommitError> {
    let mut changes = Changes::new();
    changes.associate(
        "dialog.rule/source".parse().expect("an attribute"),
        rule.clone(),
        Value::Bytes(bytes),
        Cardinality::Many,
    );
    changes.associate(
        "doc/label".parse().expect("an attribute"),
        "doc:2".parse().expect("an entity"),
        Value::String("final".into()),
        Cardinality::Many,
    );
    branch
        .transaction()
        .assert(changes)
        .commit()
        .publish()
        .perform(operator)
        .await
        .map(|_| ())
}
async fn written(branch: &Branch, operator: &Operator) -> Result<(usize, bool)> {
    branch.refresh(operator).await?;
    let count = |selector| async move {
        let rows: Vec<_> = branch
            .claims()
            .select(selector)
            .perform(operator)
            .await?
            .collect()
            .await;
        Ok::<_, anyhow::Error>(rows.len())
    };
    let bodies = count(Selector::new().the("dialog.rule/source".parse()?)).await?;
    let beside = count(Selector::new().of("doc:2".parse()?)).await?;
    Ok((bodies, beside > 0))
}
async fn set_aside(branch: &Branch, operator: &Operator) -> Result<Vec<Entity>> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("reason".into(), Term::var("reason"));
    let predicate = serde_json::from_value(json!({
        "with": { "reason": { "the": "dialog.rule/invalid", "as": "text:" } }
    }))?;
    let rows = branch
        .query()
        .select(ConceptQuery { predicate, terms })
        .perform(operator)
        .try_vec()
        .await?;
    Ok(rows.iter().map(|row| row.entity().clone()).collect())
}
fn keyed_by_an_entity(bytes: Vec<u8>) -> Vec<u8> {
    let text = b"dtext";
    let found: Vec<usize> = (0..bytes.len())
        .filter(|at| bytes[*at..].starts_with(text))
        .collect();
    let [at] = found[..] else {
        panic!("one type in the body, not {found:?}");
    };
    [&bytes[..at], b"fentity", &bytes[at + text.len()..]].concat()
}
#[dialog_common::test]
async fn it_sets_aside_a_rule_whose_key_says_it_is_an_entity() -> Result<()> {
    let var = |name: &str| json!({ "?": { "name": name } });
    let entry = json!({
        "assert": { "the": { "domain": "doc.part", "keyed": "dictionary" }, "cardinality": "many" },
        "where": {
            "of": var("e"),
            "is": var("v"),
            "key": { "?": { "name": "k", "type": { "type": { "text": {} } } } }
        }
    });
    let label = json!({
        "assert": { "the": { "symbol:": "doc/label" }, "cardinality": "many" },
        "where": { "of": var("e"), "is": var("l") }
    });
    let head = json!([{
        "attribute": { "the": "out/f0", "cardinality": "many" }, "of": var("e"), "is": var("k")
    }]);
    let deduced: DeduceDescriptor =
        serde_json::from_value(json!({ "deduce": head, "when": [entry] }))?;
    let induced: InduceDescriptor =
        serde_json::from_value(json!({ "induce": { "assert": head }, "when": [entry, label] }))?;
    let (deduced, induced) = (deduced.compile()?, induced.compile()?);
    let mut stored = [Changes::new(), Changes::new()];
    deduced.clone().assert(&mut stored[0]);
    induced.clone().assert(&mut stored[1]);
    let rules = [
        (deduced.this(), deduced.encode()),
        (induced.this(), induced.encode()),
    ];

    for ((rule, body), mut peer) in rules.into_iter().zip(stored) {
        let body = keyed_by_an_entity(body);
        let (operator, branch) = branch().await?;
        let refused = write(&branch, &operator, &rule, body.clone()).await;
        assert!(
            matches!(
                &refused,
                Err(CommitError::InvalidRule { rule: named, reason: RuleError::Undecodable { .. } })
                    if *named == rule
            ),
            "{refused:?}"
        );
        assert_eq!(written(&branch, &operator).await?, (0, false));

        // Its index entries as they were, and the other body.
        peer.associate(
            "dialog.rule/source".parse()?,
            rule.clone(),
            Value::Bytes(body),
            Cardinality::One,
        );
        peer.associate(
            "doc.part/first".parse()?,
            "doc:1".parse()?,
            Value::String("one".into()),
            Cardinality::One,
        );
        arrive(&branch, &operator, peer).await?;
        assert_eq!(written(&branch, &operator).await?, (1, false));
        let read = async |the: &str| -> Result<usize> {
            let mut terms = Parameters::new();
            terms.insert("this".into(), Term::var("this"));
            terms.insert("is".into(), Term::var("is"));
            let predicate = serde_json::from_value(json!({
                "with": { "is": { "the": the, "as": "text:", "cardinality": "many" } }
            }))?;
            let rows = branch
                .query()
                .select(ConceptQuery { predicate, terms })
                .perform(&operator)
                .try_vec()
                .await?;
            Ok(rows.len())
        };
        assert_eq!(read("out/f0").await?, 0, "it derives nothing");
        assert_eq!(read("doc/label").await?, 1);
        assert_eq!(set_aside(&branch, &operator).await?, [rule]);

        // What the effect waits on, on the entity that has a part.
        branch
            .transaction()
            .assert(
                dialog_query::the!("doc/label")
                    .of("doc:1".parse::<Entity>()?)
                    .is("final".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;
        assert_eq!(read("out/f0").await?, 0, "it writes nothing");
        assert!(read("doc/label").await? > 0);
    }
    Ok(())
}

#[dialog_common::test]
async fn zz_each() -> Result<()> {
    let var = |name: &str| json!({ "?": { "name": name } });
    let entry = json!({
        "assert": { "the": { "domain": "doc.part", "keyed": "dictionary" }, "cardinality": "many" },
        "where": {
            "of": var("e"),
            "is": var("v"),
            "key": { "?": { "name": "k", "type": { "type": { "text": {} } } } }
        }
    });
    let label = json!({
        "assert": { "the": { "symbol:": "doc/label" }, "cardinality": "many" },
        "where": { "of": var("e"), "is": var("l") }
    });
    let head = json!([{
        "attribute": { "the": "out/f0", "cardinality": "many" }, "of": var("e"), "is": var("k")
    }]);
    let deduced: DeduceDescriptor =
        serde_json::from_value(json!({ "deduce": head, "when": [entry] }))?;
    let induced: InduceDescriptor =
        serde_json::from_value(json!({ "induce": { "assert": head }, "when": [entry, label] }))?;
    let (deduced, induced) = (deduced.compile()?, induced.compile()?);
    let mut stored = [Changes::new(), Changes::new()];
    deduced.clone().assert(&mut stored[0]);
    induced.clone().assert(&mut stored[1]);
    let rules = [
        (deduced.this(), deduced.encode()),
        (induced.this(), induced.encode()),
    ];

    for act in 0..6 { for ((rule, body), mut peer) in rules.clone().into_iter().zip(stored.clone()) {
        let body = keyed_by_an_entity(body);
        let (operator, branch) = branch().await?;
        // Its index entries as they were, and the other body.
        peer.associate(
            "dialog.rule/source".parse()?,
            rule.clone(),
            Value::Bytes(body),
            Cardinality::One,
        );
        peer.associate(
            "doc.part/first".parse()?,
            "doc:1".parse()?,
            Value::String("one".into()),
            Cardinality::One,
        );
        arrive(&branch, &operator, peer).await?;
        assert_eq!(written(&branch, &operator).await?, (1, false));
        let read = async |the: &str| -> Result<usize> {
            let mut terms = Parameters::new();
            terms.insert("this".into(), Term::var("this"));
            terms.insert("is".into(), Term::var("is"));
            let predicate = serde_json::from_value(json!({
                "with": { "is": { "the": the, "as": "text:", "cardinality": "many" } }
            }))?;
            let rows = branch
                .query()
                .select(ConceptQuery { predicate, terms })
                .perform(&operator)
                .try_vec()
                .await?;
            Ok(rows.len())
        };
        use futures_util::FutureExt as _;
        macro_rules! tried { ($what:expr, $does:expr) => {
            match std::panic::AssertUnwindSafe($does).catch_unwind().await {
                Ok(did) => eprintln!("EACH {} {}: {did:?}", if rule == deduced.this() { "rule" } else { "effect" }, $what),
                Err(_) => eprintln!("EACH {} {}: PANIC", if rule == deduced.this() { "rule" } else { "effect" }, $what),
            } } }
        let put = async |the: &str| -> Result<()> {
            let mut changes = Changes::new();
            changes.associate(the.parse()?, "doc:1".parse()?, Value::String("x".into()), Cardinality::Many);
            branch.transaction().assert(changes).commit().publish().perform(&operator).await?;
            branch.refresh(&operator).await?;
            Ok(())
        };
        if act == 0 { tried!("read an unrelated relation", read("doc/label")); }
        if act == 1 { tried!("read what it derives or writes", read("out/f0")); }
        if act == 2 { tried!("read dialog.rule/invalid", set_aside(&branch, &operator)); }
        if act == 3 { tried!("write an unrelated relation", put("doc/other")); }
        if act == 4 { tried!("write the relation it reads", put("doc/label")); }
        if act == 5 { tried!("write an entry it reads", put("doc.part/second")); }
    } }
    Ok(())
}

/// A field over a collection, its key typed as an entity: accepted, so it must run.
#[dialog_common::test]
async fn zz_field_runs() -> Result<()> {
    for types in ["text", "entity"] {
        let var = |name: &str| json!({ "?": { "name": name } });
        let held = json!({ "with": { "part": { "the": { "domain": "doc.part", "keyed": "dictionary" }, "cardinality": "many", "as": "text:" } } });
        let key = json!({ "?": { "name": "k", "type": { "type": { types: {} } } } });
        let rule: DeductiveRuleDescriptor = serde_json::from_value(json!({
            "deduce": { "with": { "k": { "the": "out/f0", "cardinality": "many", "as": "text:" } } },
            "when": [{ "assert": held, "where": { "this": var("this"), "part": { "the": key, "is": var("p") } } }]
        }))?;
        let rule = rule.compile()?;
        eprintln!("FIELD {types}: {}", String::from_utf8_lossy(&rule.encode()));
        let (operator, branch) = branch().await?;
        let mut changes = Changes::new();
        changes.associate("doc.part/first".parse()?, "doc:1".parse()?, Value::String("one".into()), Cardinality::One);
        branch.transaction().assert(changes).assert(&rule).commit().publish().perform(&operator).await?;
        branch.refresh(&operator).await?;
        let mut terms = Parameters::new();
        terms.insert("this".into(), Term::var("this"));
        terms.insert("is".into(), Term::var("is"));
        let predicate: ConceptDescriptor = serde_json::from_value(json!({ "with": { "is": { "the": "out/f0", "as": "text:", "cardinality": "many" } } }))?;
        let rows = branch.query().select(ConceptQuery { predicate, terms }).perform(&operator).try_vec().await;
        eprintln!("FIELD {types}: {:?}, set aside {:?}", rows.map(|rows| rows.len()), set_aside(&branch, &operator).await?);
    }
    Ok(())
}
