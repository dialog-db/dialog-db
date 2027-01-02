//! Rules are found by the relation's identifier and type. Two rules that
//! conclude one identifier under two types (a `{:v integer}` head and a
//! `{:v text}` head) are two attributes: a read under each type finds its
//! own rule, a read under no type finds both, as it reads stored facts of
//! every type, and numbers are one band, so a read under any number type
//! finds a rule under any other. Neither rule is set aside.
//!
//! The rules are written here as a peer's data arrives (`arrive`, then
//! pulls between replicas), never through the checked local API, and each
//! case runs on the volatile and the filesystem providers. Each case
//! takes operations together, since two typed rules meet only in
//! combination: two orders of arrival, typed and untyped reads, a stored
//! fact beside a rule, a retraction, a rule set aside beside a typed
//! sibling, and two number types.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::sync::atomic::Ordering;

use anyhow::Result;
use dialog_corpus::{Changes, Entity, Statement as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::query::Output as _;
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::types::{Any, Scalar};
use dialog_query::{
    ConceptConclusion, ConceptDescriptor, ConceptQuery, DeductiveRule, Parameters, Term, the,
};

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};
use crate::{Branch, Download};

/// `x/v` derived from `x/<from>`, both typed `as`.
fn deriving(from: &str, as_: &str) -> Result<DeductiveRule> {
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
        "deduce": { "with": { "v": { "the": "x/v", "as": as_ } } },
        "when": [{
            "assert": { "with": { "value": { "the": format!("x/{from}"), "as": as_ } } },
            "where": {
                "this": { "?": { "name": "this" } },
                "value": { "?": { "name": "v" } }
            }
        }]
    }))?;
    Ok(descriptor.compile()?)
}

/// `x/v` as an integer, derived from `x/n`.
fn integer() -> Result<DeductiveRule> {
    deriving("n", "integer:")
}

/// `x/v` as text, derived from `x/s`.
fn text() -> Result<DeductiveRule> {
    deriving("s", "text:")
}

/// `x/v` as a float, derived from `x/f`.
fn float() -> Result<DeductiveRule> {
    deriving("f", "float:")
}

/// Land `changes` on `branch` as a peer's data arrives.
async fn land<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
    changes: Changes,
) -> Result<()> {
    arrive(branch, operator, changes).await?;
    Ok(())
}

/// Land `rule` on `branch` as a peer's data arrives.
async fn plant<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
    rule: &DeductiveRule,
) -> Result<()> {
    let mut changes = Changes::new();
    rule.clone().assert(&mut changes);
    land(branch, operator, changes).await
}

/// Withdraw `rule` from `branch` as a peer's retraction arrives.
async fn uproot<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
    rule: &DeductiveRule,
) -> Result<()> {
    let mut changes = Changes::new();
    rule.clone().retract(&mut changes);
    land(branch, operator, changes).await
}

/// Pull `from` into `into`.
async fn pull<S: PeerSpace>(
    into: &Branch,
    from: &Branch,
    operator: &Peer<S, Session>,
) -> Result<()> {
    into.pull(Download::MinimalRanges)
        .from(from)
        .perform(operator)
        .await?;
    Ok(())
}

/// A read of `x/v` typed `as` (none for `None`), every value when
/// `many`, of `of` or of any entity.
fn query(as_: Option<&str>, many: bool, of: Option<&Entity>) -> Result<ConceptQuery> {
    let mut field = serde_json::json!({ "the": "x/v" });
    if let Some(as_) = as_ {
        field["as"] = serde_json::json!(as_);
    }
    if many {
        field["cardinality"] = serde_json::json!("many");
    }
    let predicate: ConceptDescriptor =
        serde_json::from_value(serde_json::json!({ "with": { "value": field } }))?;
    let mut terms = Parameters::new();
    terms.insert(
        "this".to_string(),
        match of {
            Some(of) => Term::<Any>::constant(of.clone()),
            None => Term::<Any>::var("this"),
        },
    );
    terms.insert("value".to_string(), Term::<Any>::var("value"));
    Ok(ConceptQuery { predicate, terms })
}

/// Each answer spelled `<entity> <value>`, sorted.
fn spelled(rows: &[ConceptConclusion]) -> Result<Vec<String>> {
    let mut spelled: Vec<String> = rows
        .iter()
        .map(|row| {
            let value = row.source().lookup(&Term::<Any>::var("value"))?.content()?;
            Ok(format!("{} {}", row.get::<Entity>("this")?, spell(&value)))
        })
        .collect::<Result<_>>()?;
    spelled.sort();
    Ok(spelled)
}

/// A value spelled with its type, so that an integer `1` and a float
/// `1.0` differ.
fn spell(value: &Value) -> String {
    match value {
        Value::String(text) => format!("text:{text}"),
        Value::SignedInt(number) => format!("integer:{number}"),
        Value::UnsignedInt(number) => format!("natural:{number}"),
        Value::Float(number) => format!("float:{number}"),
        other => format!("{other:?}"),
    }
}

/// What a read of `x/v` typed `as` answers on `branch`, spelled.
async fn read<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
    as_: Option<&str>,
    many: bool,
    of: Option<&Entity>,
) -> Result<Vec<String>> {
    let rows = branch
        .select(query(as_, many, of)?)
        .perform(operator)
        .try_vec()
        .await?;
    spelled(&rows)
}

/// The rules `branch` answers under `attribute`, with what each is
/// answered with, typed `as`, sorted.
async fn answered<S: PeerSpace, T: Scalar + Ord>(
    branch: &Branch,
    operator: &Peer<S, Session>,
    attribute: &str,
    as_: &str,
) -> Result<Vec<(Entity, T)>> {
    let predicate: ConceptDescriptor = serde_json::from_value(serde_json::json!({ "with": {
        "value": { "the": attribute, "as": as_ }
    }}))?;
    let mut terms = Parameters::new();
    terms.insert("this".to_string(), Term::<Any>::var("this"));
    terms.insert("value".to_string(), Term::<Any>::var("value"));
    let rows = branch
        .select(ConceptQuery { predicate, terms })
        .perform(operator)
        .try_vec()
        .await?;
    let mut listed: Vec<(Entity, T)> = rows
        .iter()
        .map(|row| Ok((row.get::<Entity>("this")?, row.get::<T>("value")?)))
        .collect::<Result<_>>()?;
    listed.sort();
    Ok(listed)
}

/// The rules `branch` sets aside, and those it answers as errors.
async fn set_aside<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
) -> Result<(Vec<Entity>, Vec<(Entity, String)>)> {
    let quarantined = answered::<_, Entity>(branch, operator, "dialog.rule/quarantined", "entity:")
        .await?
        .into_iter()
        .map(|(rule, _)| rule)
        .collect();
    let errors = answered::<_, String>(branch, operator, "dialog.rule/error", "text:").await?;
    Ok((quarantined, errors))
}

/// `<entity> <value>` for one answer.
fn row(of: &Entity, value: &str) -> String {
    format!("{of} {value}")
}

/// Two peers each write one definition of `x/v`: the first an integer,
/// the second text, written after data so that the two stand at
/// different editions. Two replicas pull them in opposite orders. Each
/// opens, sets nothing aside and answers no error; an integer read finds
/// the integer rule alone, a text read the text rule alone, a float read
/// the integer rule through the number band, and a read under no type
/// both (every value under cardinality many, one of the two under
/// cardinality one, as a cell of stored facts of two types elects one);
/// a subscription to each typed read answers as the select does; and an
/// unrelated read answers as before. Then the first peer retracts its
/// integer definition and both replicas pull it: the integer read answers
/// nothing, the text read as before, and the standing text subscription
/// reports no change.
async fn both_orders_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let (alice, unrelated): (Entity, Entity) = ("id:alice".parse()?, "id:other".parse()?);
    let (integer, text) = (integer()?, text()?);

    let first = repo.branch("first").open().perform(operator).await?;
    plant(&first, operator, &integer).await?;
    let second = repo.branch("second").open().perform(operator).await?;
    second
        .transaction()
        .assert(the!("x/n").of(alice.clone()).is(1i64))
        .assert(the!("x/s").of(alice.clone()).is("one".to_string()))
        .assert(the!("x/w").of(unrelated.clone()).is("w".to_string()))
        .commit()
        .publish()
        .perform(operator)
        .await?;
    plant(&second, operator, &text).await?;

    let one = repo.branch("one").open().perform(operator).await?;
    let other = repo.branch("other").open().perform(operator).await?;
    pull(&one, &first, operator).await?;
    pull(&one, &second, operator).await?;
    pull(&other, &second, operator).await?;
    pull(&other, &first, operator).await?;

    let mut seen = Vec::new();
    let mut subscriptions = Vec::new();
    for (name, replica) in [("one", &one), ("other", &other)] {
        let reopened = repo.branch(name).open().perform(operator).await?;
        assert_eq!(reopened.revision(), replica.revision(), "{name}");
        assert_eq!(
            set_aside(replica, operator).await?,
            (vec![], vec![]),
            "{name}: neither definition is set aside"
        );
        let integers = read(replica, operator, Some("integer:"), false, Some(&alice)).await?;
        assert_eq!(integers, vec![row(&alice, "integer:1")], "{name}");
        let texts = read(replica, operator, Some("text:"), false, Some(&alice)).await?;
        assert_eq!(texts, vec![row(&alice, "text:one")], "{name}");
        assert_eq!(
            read(replica, operator, Some("float:"), false, Some(&alice)).await?,
            vec![row(&alice, "float:1")],
            "{name}: a float read finds the integer rule, numbers being one band"
        );
        assert_eq!(
            read(replica, operator, Some("boolean:"), true, None).await?,
            Vec::<String>::new(),
            "{name}: no rule concludes x/v as a boolean"
        );
        assert_eq!(
            read(replica, operator, None, true, None).await?,
            vec![row(&alice, "integer:1"), row(&alice, "text:one")],
            "{name}: a read under no type finds both rules"
        );
        let elected = read(replica, operator, None, false, Some(&alice)).await?;
        assert!(
            elected == vec![row(&alice, "integer:1")] || elected == vec![row(&alice, "text:one")],
            "{name}: a cardinality-one read under no type elects one value: {elected:?}"
        );
        // Every way the accepted rules are used: a subscription answers
        // what the select does.
        for (as_, expected) in [("integer:", &integers), ("text:", &texts)] {
            let mut subscription = replica.subscribe(query(Some(as_), false, Some(&alice))?);
            subscription.poll(operator).await?;
            assert_eq!(
                &spelled(subscription.results())?,
                expected,
                "{name}: the {as_} subscription"
            );
            subscriptions.push((name, as_, subscription));
        }
        assert_eq!(
            answered::<_, String>(replica, operator, "x/w", "text:").await?,
            vec![(unrelated.clone(), "w".to_string())],
            "{name}: an unrelated read answers as before"
        );
        seen.push((integers, texts, elected));
    }
    assert_eq!(seen[0], seen[1], "both replicas answer alike");

    // The first peer retracts the integer definition; both replicas
    // pull the retraction.
    uproot(&first, operator, &integer).await?;
    pull(&one, &first, operator).await?;
    pull(&other, &first, operator).await?;
    for (name, replica) in [("one", &one), ("other", &other)] {
        assert_eq!(set_aside(replica, operator).await?, (vec![], vec![]));
        assert_eq!(
            read(replica, operator, Some("integer:"), true, Some(&alice)).await?,
            Vec::<String>::new(),
            "{name}: the retracted definition answers nothing"
        );
        assert_eq!(
            read(replica, operator, Some("text:"), false, Some(&alice)).await?,
            vec![row(&alice, "text:one")],
            "{name}: the other keeps answering"
        );
        assert_eq!(
            read(replica, operator, None, true, None).await?,
            vec![row(&alice, "text:one")],
            "{name}"
        );
    }
    for (name, as_, mut subscription) in subscriptions {
        let delta = subscription.poll(operator).await?;
        let expected = match as_ {
            "integer:" => vec![],
            _ => vec![row(&alice, "text:one")],
        };
        assert_eq!(
            spelled(subscription.results())?,
            expected,
            "{name}: the {as_} subscription after the retraction: {delta:?}"
        );
    }
    Ok(())
}

/// One replica holds the integer definition and data for both types,
/// and stands subscriptions to an integer, a text and an untyped read.
/// The text definition arrives from a peer: the integer subscription
/// is unchanged and the text and untyped ones gain the text value. Then
/// the text definition is retracted as a peer's data arrives: the text
/// subscription loses it, and the integer one is still unchanged.
async fn subscribed_arrival_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let alice: Entity = "id:alice".parse()?;
    let (integer, text) = (integer()?, text()?);
    let branch = repo.branch("main").open().perform(operator).await?;
    branch
        .transaction()
        .assert(the!("x/n").of(alice.clone()).is(1i64))
        .assert(the!("x/s").of(alice.clone()).is("one".to_string()))
        .commit()
        .publish()
        .perform(operator)
        .await?;
    plant(&branch, operator, &integer).await?;

    let mut integers = branch.subscribe(query(Some("integer:"), false, None)?);
    let mut texts = branch.subscribe(query(Some("text:"), false, None)?);
    let mut untyped = branch.subscribe(query(None, true, None)?);
    integers.poll(operator).await?;
    texts.poll(operator).await?;
    untyped.poll(operator).await?;
    assert_eq!(spelled(integers.results())?, vec![row(&alice, "integer:1")]);
    assert_eq!(spelled(texts.results())?, Vec::<String>::new());
    assert_eq!(spelled(untyped.results())?, vec![row(&alice, "integer:1")]);

    plant(&branch, operator, &text).await?;
    integers.poll(operator).await?;
    texts.poll(operator).await?;
    untyped.poll(operator).await?;
    assert_eq!(
        spelled(integers.results())?,
        vec![row(&alice, "integer:1")],
        "the integer read does not see the text definition"
    );
    assert_eq!(spelled(texts.results())?, vec![row(&alice, "text:one")]);
    assert_eq!(
        spelled(untyped.results())?,
        vec![row(&alice, "integer:1"), row(&alice, "text:one")]
    );
    assert_eq!(set_aside(&branch, operator).await?, (vec![], vec![]));

    uproot(&branch, operator, &text).await?;
    integers.poll(operator).await?;
    texts.poll(operator).await?;
    untyped.poll(operator).await?;
    assert_eq!(
        spelled(integers.results())?,
        vec![row(&alice, "integer:1")],
        "the integer definition keeps answering"
    );
    assert_eq!(spelled(texts.results())?, Vec::<String>::new());
    assert_eq!(spelled(untyped.results())?, vec![row(&alice, "integer:1")]);
    Ok(())
}

/// A stored text fact of `x/v` beside a rule concluding `x/v` as an
/// integer, the rule arriving from a peer: the integer read answers the
/// rule's value, the text read the stored fact, and the untyped read
/// both. Each type's answer comes from its own source.
async fn stored_beside_rule_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let (alice, bob): (Entity, Entity) = ("id:alice".parse()?, "id:bob".parse()?);
    let branch = repo.branch("main").open().perform(operator).await?;
    branch
        .transaction()
        .assert(the!("x/n").of(alice.clone()).is(1i64))
        .assert(the!("x/v").of(alice.clone()).is("stored".to_string()))
        .assert(the!("x/v").of(bob.clone()).is("only stored".to_string()))
        .commit()
        .publish()
        .perform(operator)
        .await?;
    plant(&branch, operator, &integer()?).await?;

    assert_eq!(
        read(&branch, operator, Some("integer:"), false, None).await?,
        vec![row(&alice, "integer:1")]
    );
    assert_eq!(
        read(&branch, operator, Some("text:"), false, None).await?,
        vec![row(&alice, "text:stored"), row(&bob, "text:only stored")]
    );
    assert_eq!(
        read(&branch, operator, None, true, None).await?,
        vec![
            row(&alice, "integer:1"),
            row(&alice, "text:stored"),
            row(&bob, "text:only stored")
        ]
    );
    let mut texts = branch.subscribe(query(Some("text:"), false, None)?);
    texts.poll(operator).await?;
    assert_eq!(
        spelled(texts.results())?,
        vec![row(&alice, "text:stored"), row(&bob, "text:only stored")]
    );
    assert_eq!(set_aside(&branch, operator).await?, (vec![], vec![]));
    Ok(())
}

/// Two text rules arrive that close a cycle through an absence test
/// (`x/v` as text unless `x/q`, and `x/q` from `x/v` as text), beside
/// the integer rule. The analysis sets a text rule aside for the cycle,
/// never the integer rule, whose read neither closes nor reaches the
/// cycle: the integer read answers as before, under a select and a
/// subscription, and the rule set aside is reported as a cycle.
async fn set_aside_beside_sibling_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let alice: Entity = "id:alice".parse()?;
    let negating: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
        "deduce": { "with": { "v": { "the": "x/v", "as": "text:" } } },
        "when": [{
            "assert": { "with": { "s": { "the": "x/s", "as": "text:" } } },
            "where": { "this": { "?": { "name": "this" } }, "s": { "?": { "name": "v" } } }
        }],
        "unless": [{
            "assert": { "with": { "q": { "the": "x/q", "as": "boolean:" } } },
            "where": { "this": { "?": { "name": "this" } }, "q": true }
        }]
    }))?;
    let closing: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
        "deduce": { "with": { "q": { "the": "x/q", "as": "boolean:" } } },
        "when": [{
            "assert": { "with": { "v": { "the": "x/v", "as": "text:" } } },
            "where": { "this": { "?": { "name": "this" } }, "v": { "?": { "name": "seen" } } }
        }, {
            "assert": { "with": { "b": { "the": "x/b", "as": "boolean:" } } },
            "where": { "this": { "?": { "name": "this" } }, "b": { "?": { "name": "q" } } }
        }]
    }))?;
    let (negating, closing, integer) = (negating.compile()?, closing.compile()?, integer()?);

    let branch = repo.branch("main").open().perform(operator).await?;
    branch
        .transaction()
        .assert(the!("x/n").of(alice.clone()).is(1i64))
        .assert(the!("x/s").of(alice.clone()).is("one".to_string()))
        .assert(the!("x/b").of(alice.clone()).is(true))
        .commit()
        .publish()
        .perform(operator)
        .await?;
    plant(&branch, operator, &integer).await?;
    let mut integers = branch.subscribe(query(Some("integer:"), false, None)?);
    integers.poll(operator).await?;
    plant(&branch, operator, &negating).await?;
    plant(&branch, operator, &closing).await?;

    let (quarantined, errors) = set_aside(&branch, operator).await?;
    assert!(
        !quarantined.is_empty()
            && quarantined
                .iter()
                .all(|rule| *rule == negating.this() || *rule == closing.this()),
        "a rule of the cycle is set aside, never the integer rule: {quarantined:?}"
    );
    assert!(
        errors
            .iter()
            .all(|(rule, error)| *rule != integer.this() && error.starts_with("cycle: ")),
        "{errors:?}"
    );
    assert_eq!(
        read(&branch, operator, Some("integer:"), false, None).await?,
        vec![row(&alice, "integer:1")],
        "the integer rule answers beside the cycle"
    );
    integers.poll(operator).await?;
    assert_eq!(spelled(integers.results())?, vec![row(&alice, "integer:1")]);
    // An untyped read reaches the cycle and still answers the integer.
    let untyped = read(&branch, operator, None, true, None).await?;
    assert!(
        untyped.contains(&row(&alice, "integer:1")),
        "the untyped read answers the integer rule: {untyped:?}"
    );
    Ok(())
}

/// An integer rule and a float rule concluding `x/v`, arriving from two
/// peers in either order, are one number band: an integer read sees the
/// integer rule's value and each float value through the integer view
/// (its floor, `2.5` as `2`), a float read sees both, and a text read
/// neither. A stored integer and a stored float of `x/v` read the same
/// way beside them, which is how a number read sees stored numbers of
/// every number type.
async fn two_numbers_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let (alice, bob, carol, dave): (Entity, Entity, Entity, Entity) = (
        "id:alice".parse()?,
        "id:bob".parse()?,
        "id:carol".parse()?,
        "id:dave".parse()?,
    );
    let (integer, float) = (integer()?, float()?);

    let source = repo.branch("source").open().perform(operator).await?;
    source
        .transaction()
        .assert(the!("x/n").of(alice.clone()).is(1i64))
        .assert(the!("x/f").of(bob.clone()).is(2.5f64))
        .assert(the!("x/f").of(carol.clone()).is(4.0f64))
        .assert(the!("x/v").of(carol.clone()).is(3i64))
        .assert(the!("x/v").of(dave.clone()).is(5.5f64))
        .commit()
        .publish()
        .perform(operator)
        .await?;
    let ints = repo.branch("ints").open().perform(operator).await?;
    plant(&ints, operator, &integer).await?;
    let floats = repo.branch("floats").open().perform(operator).await?;
    plant(&floats, operator, &float).await?;

    let one = repo.branch("one").open().perform(operator).await?;
    let other = repo.branch("other").open().perform(operator).await?;
    for (replica, order) in [(&one, [&ints, &floats]), (&other, [&floats, &ints])] {
        pull(replica, &source, operator).await?;
        for from in order {
            pull(replica, from, operator).await?;
        }
    }
    for (name, replica) in [("one", &one), ("other", &other)] {
        assert_eq!(set_aside(replica, operator).await?, (vec![], vec![]));
        assert_eq!(
            read(replica, operator, Some("integer:"), true, None).await?,
            vec![
                row(&alice, "integer:1"),
                row(&bob, "integer:2"),
                row(&carol, "integer:3"),
                row(&carol, "integer:4"),
                row(&dave, "integer:5"),
            ],
            "{name}: an integer read sees the float rule's values as it sees a stored float"
        );
        assert_eq!(
            read(replica, operator, Some("float:"), true, None).await?,
            vec![
                row(&alice, "float:1"),
                row(&bob, "float:2.5"),
                row(&carol, "float:3"),
                row(&carol, "float:4"),
                row(&dave, "float:5.5"),
            ],
            "{name}: a float read sees both rules and the stored integer"
        );
        assert_eq!(
            read(replica, operator, Some("text:"), true, None).await?,
            Vec::<String>::new(),
            "{name}"
        );
        let mut subscription = replica.subscribe(query(Some("float:"), true, Some(&bob))?);
        subscription.poll(operator).await?;
        assert_eq!(
            spelled(subscription.results())?,
            vec![row(&bob, "float:2.5")]
        );
    }
    Ok(())
}

/// A read evaluates the definitions its type reads, and no other: of an
/// integer, a text and a float rule concluding `x/v`, each from a relation
/// of its own, a text read selects the text rule's alone, a read under no
/// type every one's, and an integer or a float read both number rules'.
/// That is a saving and no part of the answer: with every definition
/// evaluated whatever the type, each read answers the same, one value and
/// many, of an entity all three derive a value of and of one apiece.
async fn evaluated_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let every: Entity = "id:every".parse()?;
    let mut answers = Vec::new();
    for untyped in [false, true] {
        let name = format!("untyped-{untyped}");
        let branch = repo.branch(name).open().perform(operator).await?;
        branch
            .transaction()
            .assert(the!("x/n").of(every.clone()).is(1i64))
            .assert(the!("x/s").of(every.clone()).is("one".to_string()))
            .assert(the!("x/f").of(every.clone()).is(2.5f64))
            .assert(the!("x/n").of("id:n".parse::<Entity>()?).is(3i64))
            .assert(
                the!("x/s")
                    .of("id:s".parse::<Entity>()?)
                    .is("s".to_string()),
            )
            .assert(the!("x/f").of("id:f".parse::<Entity>()?).is(4.5f64))
            .commit()
            .publish()
            .perform(operator)
            .await?;
        for rule in [integer()?, text()?, float()?] {
            plant(&branch, operator, &rule).await?;
        }
        let cache = branch.rule_cache();
        cache.untyped.store(untyped, Ordering::Relaxed);
        for many in [true, false] {
            for (as_, reads) in [
                (Some("text:"), &["x/s"][..]),
                (Some("integer:"), &["x/f", "x/n"]),
                (Some("float:"), &["x/f", "x/n"]),
                (None, &["x/f", "x/n", "x/s"]),
            ] {
                cache.selected.lock().clear();
                let mut answered = read(&branch, operator, as_, many, None).await?;
                answered.extend(read(&branch, operator, as_, many, Some(&every)).await?);
                answers.push((untyped, as_, many, answered));
                let reads = if untyped {
                    &["x/f", "x/n", "x/s"]
                } else {
                    reads
                };
                let selected = cache.selected.lock();
                let mut evaluated: Vec<&str> = ["x/f", "x/n", "x/s"]
                    .into_iter()
                    .filter(|source| selected.contains(*source))
                    .collect();
                evaluated.sort();
                assert_eq!(evaluated, reads, "{as_:?}, many: {many}");
            }
        }
    }
    let (typed, untyped) = answers.split_at(answers.len() / 2);
    for (typed, untyped) in typed.iter().zip(untyped) {
        assert!(!typed.3.is_empty(), "{typed:?}");
        assert_eq!(
            (typed.1, typed.2, &typed.3),
            (untyped.1, untyped.2, &untyped.3)
        );
    }
    Ok(())
}

/// Every case, on one provider.
macro_rules! cases {
    ($provider:ident, $root:ident = $make:expr, $session:expr) => {
        mod $provider {
            use super::*;

            #[dialog_common::test]
            async fn it_answers_two_synced_definitions_typing_a_relation_each_under_its_type()
            -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                both_orders_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_keeps_a_typed_subscription_to_its_rule_as_a_rule_of_another_type_comes_and_goes()
            -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                subscribed_arrival_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_answers_a_stored_fact_and_a_rule_of_another_type_each_under_its_type()
            -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                stored_beside_rule_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_keeps_a_typed_rule_answering_beside_a_rule_of_another_type_set_aside()
            -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                set_aside_beside_sibling_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_reads_an_integer_and_a_float_rule_of_one_relation_as_one_number_band()
            -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                two_numbers_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_evaluates_only_the_definitions_a_reads_type_reads() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                evaluated_scenario(&session, &peer).await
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
