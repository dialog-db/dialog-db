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
    query_of("x/v", as_, many, of)
}

/// A read of `the` typed `as` (none for `None`), every value when
/// `many`, of `of` or of any entity.
fn query_of(the: &str, as_: Option<&str>, many: bool, of: Option<&Entity>) -> Result<ConceptQuery> {
    let mut field = serde_json::json!({ "the": the });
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
        Value::Boolean(flag) => format!("boolean:{flag}"),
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
    read_of(branch, operator, "x/v", as_, many, of).await
}

/// What a read of `the` typed `as` answers on `branch`, spelled.
async fn read_of<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
    the: &str,
    as_: Option<&str>,
    many: bool,
    of: Option<&Entity>,
) -> Result<Vec<String>> {
    let rows = branch
        .select(query_of(the, as_, many, of)?)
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

/// A variable term named `name`.
fn var(name: &str) -> serde_json::Value {
    serde_json::json!({ "?": { "name": name } })
}

/// A premise reading `the` typed `as` (none for `None`) of `?this`,
/// its value `value`.
fn premise(the: &str, as_: Option<&str>, value: serde_json::Value) -> serde_json::Value {
    let mut field = serde_json::json!({ "the": the });
    if let Some(as_) = as_ {
        field["as"] = serde_json::json!(as_);
    }
    serde_json::json!({
        "assert": { "with": { "value": field } },
        "where": { "this": var("this"), "value": value }
    })
}

/// A rule concluding `the` typed `as` (no type for `""`) of `?this` with
/// the value `?out`, from `when`, unless any of `unless`.
fn rule(
    the: &str,
    as_: &str,
    when: Vec<serde_json::Value>,
    unless: Vec<serde_json::Value>,
) -> Result<DeductiveRule> {
    let mut head = serde_json::json!({ "the": the });
    if !as_.is_empty() {
        head["as"] = serde_json::json!(as_);
    }
    let mut descriptor = serde_json::json!({
        "deduce": { "with": { "out": head } },
        "when": when,
    });
    if !unless.is_empty() {
        descriptor["unless"] = serde_json::json!(unless);
    }
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(descriptor)?;
    Ok(descriptor.compile()?)
}

/// Land each rule of `rules` on `branch` in one arrival.
async fn plant_all<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
    rules: &[&DeductiveRule],
) -> Result<()> {
    let mut changes = Changes::new();
    for rule in rules {
        (*rule).clone().assert(&mut changes);
    }
    land(branch, operator, changes).await
}

/// Two replicas, `one` pulling `first` then `second` and `other` the
/// other way round, each after `data`.
async fn both_orders<S: PeerSpace>(
    repo: &crate::Repository,
    operator: &Peer<S, Session>,
    data: &Branch,
    first: &Branch,
    second: &Branch,
) -> Result<[Branch; 2]> {
    let one = repo.branch("one").open().perform(operator).await?;
    let other = repo.branch("other").open().perform(operator).await?;
    for (replica, order) in [(&one, [first, second]), (&other, [second, first])] {
        pull(replica, data, operator).await?;
        for from in order {
            pull(replica, from, operator).await?;
        }
    }
    Ok([one, other])
}

/// A recursion through `x/v` as an integer and `y/w`, beside a text rule
/// of `x/v` that the recursion reads through a rule of `y/w`:
///
/// - `x/v:integer` from `x/n`, and from `y/w`;
/// - `y/w` from `x/v:integer`, and from `x/v:text` and `x/k`;
/// - `x/v:text` from `x/s`.
///
/// The text read is no member of the recursion (nothing it reads is), so
/// the rule of `y/w` reading it reads every text value, and what it
/// derives comes back round into `x/v:integer`. Whichever read is made
/// first, `y/w` and `x/v:integer` answer what the text rule feeds them,
/// and nothing is set aside.
async fn recursion_beside_type_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let (alice, bob): (Entity, Entity) = ("id:alice".parse()?, "id:bob".parse()?);
    let base = rule(
        "x/v",
        "integer:",
        vec![premise("x/n", Some("integer:"), var("out"))],
        vec![],
    )?;
    let back = rule(
        "x/v",
        "integer:",
        vec![premise("y/w", Some("integer:"), var("out"))],
        vec![],
    )?;
    let forth = rule(
        "y/w",
        "integer:",
        vec![premise("x/v", Some("integer:"), var("out"))],
        vec![],
    )?;
    let text = rule(
        "x/v",
        "text:",
        vec![premise("x/s", Some("text:"), var("out"))],
        vec![],
    )?;
    let through = rule(
        "y/w",
        "integer:",
        vec![
            premise("x/v", Some("text:"), var("seen")),
            premise("x/k", Some("integer:"), var("out")),
        ],
        vec![],
    )?;

    let data = repo.branch("data").open().perform(operator).await?;
    data.transaction()
        .assert(the!("x/s").of(alice.clone()).is("a".to_string()))
        .assert(the!("x/k").of(alice.clone()).is(7i64))
        .assert(the!("x/n").of(bob.clone()).is(1i64))
        .commit()
        .publish()
        .perform(operator)
        .await?;
    let first = repo.branch("first").open().perform(operator).await?;
    plant_all(&first, operator, &[&base, &back, &forth]).await?;
    let second = repo.branch("second").open().perform(operator).await?;
    plant_all(&second, operator, &[&text, &through]).await?;
    let [one, other] = both_orders(&repo, operator, &data, &first, &second).await?;

    let integers = vec![row(&alice, "integer:7"), row(&bob, "integer:1")];
    // `one` is read by `y/w` first, `other` by `x/v:integer` first.
    for (name, replica, w_first) in [("one", &one, true), ("other", &other, false)] {
        if w_first {
            assert_eq!(
                read_of(replica, operator, "y/w", Some("integer:"), true, None).await?,
                integers,
                "{name}: y/w answers what the text rule feeds it"
            );
        }
        assert_eq!(
            read(replica, operator, Some("integer:"), true, None).await?,
            integers,
            "{name}: x/v as an integer answers what comes back round from the text rule"
        );
        assert_eq!(
            read_of(replica, operator, "y/w", Some("integer:"), true, None).await?,
            integers,
            "{name}: y/w"
        );
        assert_eq!(
            read(replica, operator, Some("text:"), true, None).await?,
            vec![row(&alice, "text:a")],
            "{name}"
        );
        let mut subscription = replica.subscribe(query_of("y/w", Some("integer:"), true, None)?);
        subscription.poll(operator).await?;
        assert_eq!(spelled(subscription.results())?, integers, "{name}");
        assert_eq!(
            set_aside(replica, operator).await?,
            (vec![], vec![]),
            "{name}"
        );
    }
    Ok(())
}

/// A cycle through an absence test that only a sibling type's rules
/// close, reached from a read of another type:
///
/// - `x/v:integer` from `x/n`, and from `x/m` where `x/q` is true;
/// - `x/q` from `x/v:text` and `x/b`;
/// - `x/v:text` from `x/s`, unless `x/q`.
///
/// The text rule and the rule of `x/q` close a cycle through `unless`,
/// which a read of `x/v` as an integer reaches through `x/q`. A rule of
/// the cycle is set aside for it, the same one whichever order the rules
/// arrive in and whichever read is made first, and `x/q` answers nothing
/// through the cycle, so the integer read answers `x/n` alone.
async fn cycle_behind_type_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let alice: Entity = "id:alice".parse()?;
    let base = rule(
        "x/v",
        "integer:",
        vec![premise("x/n", Some("integer:"), var("out"))],
        vec![],
    )?;
    let gated = rule(
        "x/v",
        "integer:",
        vec![
            premise("x/q", Some("boolean:"), serde_json::json!(true)),
            premise("x/m", Some("integer:"), var("out")),
        ],
        vec![],
    )?;
    let closing = rule(
        "x/q",
        "boolean:",
        vec![
            premise("x/v", Some("text:"), var("seen")),
            premise("x/b", Some("boolean:"), var("out")),
        ],
        vec![],
    )?;
    let negating = rule(
        "x/v",
        "text:",
        vec![premise("x/s", Some("text:"), var("out"))],
        vec![premise("x/q", Some("boolean:"), serde_json::json!(true))],
    )?;

    let data = repo.branch("data").open().perform(operator).await?;
    data.transaction()
        .assert(the!("x/n").of(alice.clone()).is(1i64))
        .assert(the!("x/m").of(alice.clone()).is(9i64))
        .assert(the!("x/b").of(alice.clone()).is(true))
        .assert(the!("x/s").of(alice.clone()).is("a".to_string()))
        .commit()
        .publish()
        .perform(operator)
        .await?;
    let first = repo.branch("first").open().perform(operator).await?;
    plant_all(&first, operator, &[&base, &gated, &closing]).await?;
    let second = repo.branch("second").open().perform(operator).await?;
    plant_all(&second, operator, &[&negating]).await?;
    let [one, other] = both_orders(&repo, operator, &data, &first, &second).await?;

    let mut reports = Vec::new();
    // `one` is read as an integer first, `other` by its set-aside rules.
    for (name, replica, integer_first) in [("one", &one, true), ("other", &other, false)] {
        if integer_first {
            assert_eq!(
                read(replica, operator, Some("integer:"), true, None).await?,
                vec![row(&alice, "integer:1")],
                "{name}: x/q holds nothing through the cycle, so the gated rule answers nothing"
            );
        }
        let (quarantined, errors) = set_aside(replica, operator).await?;
        assert!(
            quarantined.len() == 1
                && (quarantined[0] == negating.this() || quarantined[0] == closing.this()),
            "{name}: a rule of the cycle is set aside: {quarantined:?}"
        );
        assert!(
            errors.len() == 1 && errors[0].1.starts_with("cycle: "),
            "{name}: {errors:?}"
        );
        assert_eq!(
            read(replica, operator, Some("integer:"), true, None).await?,
            vec![row(&alice, "integer:1")],
            "{name}"
        );
        assert_eq!(
            read_of(replica, operator, "x/q", Some("boolean:"), true, None).await?,
            Vec::<String>::new(),
            "{name}"
        );
        reports.push((quarantined, errors));
    }
    assert_eq!(
        reports[0], reports[1],
        "both orders set aside the same rule"
    );
    Ok(())
}

/// A program that only looks cyclic when two types of `x/v` are taken
/// for one:
///
/// - `x/v:text` from `x/s`, unless `x/q`;
/// - `x/q` from `x/v:integer` and `x/b`;
/// - `x/v:integer` from `x/n`.
///
/// It is stratified: `x/v:text` reads `x/q`, which reads `x/v:integer`,
/// which reads stored facts. Nothing is set aside, whichever read is made
/// first and whichever order the rules arrive in, and every read answers.
async fn no_cycle_across_types_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let (alice, bob): (Entity, Entity) = ("id:alice".parse()?, "id:bob".parse()?);
    let negating = rule(
        "x/v",
        "text:",
        vec![premise("x/s", Some("text:"), var("out"))],
        vec![premise("x/q", Some("boolean:"), serde_json::json!(true))],
    )?;
    let closing = rule(
        "x/q",
        "boolean:",
        vec![
            premise("x/v", Some("integer:"), var("seen")),
            premise("x/b", Some("boolean:"), var("out")),
        ],
        vec![],
    )?;
    let base = rule(
        "x/v",
        "integer:",
        vec![premise("x/n", Some("integer:"), var("out"))],
        vec![],
    )?;

    let data = repo.branch("data").open().perform(operator).await?;
    data.transaction()
        .assert(the!("x/s").of(alice.clone()).is("a".to_string()))
        .assert(the!("x/n").of(alice.clone()).is(1i64))
        .assert(the!("x/b").of(alice.clone()).is(true))
        .assert(the!("x/s").of(bob.clone()).is("b".to_string()))
        .commit()
        .publish()
        .perform(operator)
        .await?;
    let first = repo.branch("first").open().perform(operator).await?;
    plant_all(&first, operator, &[&negating]).await?;
    let second = repo.branch("second").open().perform(operator).await?;
    plant_all(&second, operator, &[&closing, &base]).await?;
    let [one, other] = both_orders(&repo, operator, &data, &first, &second).await?;

    // `one` is read as text first, `other` by what it sets aside first.
    for (name, replica, text_first) in [("one", &one, true), ("other", &other, false)] {
        if text_first {
            assert_eq!(
                read(replica, operator, Some("text:"), true, None).await?,
                vec![row(&bob, "text:b")],
                "{name}: x/q holds for alice, so the text rule answers bob alone"
            );
        }
        assert_eq!(
            set_aside(replica, operator).await?,
            (vec![], vec![]),
            "{name}: nothing is set aside"
        );
        assert_eq!(
            read(replica, operator, Some("text:"), true, None).await?,
            vec![row(&bob, "text:b")],
            "{name}"
        );
        assert_eq!(
            read_of(replica, operator, "x/q", Some("boolean:"), true, None).await?,
            vec![row(&alice, "boolean:true")],
            "{name}"
        );
        assert_eq!(
            read(replica, operator, Some("integer:"), true, None).await?,
            vec![row(&alice, "integer:1")],
            "{name}"
        );
        assert_eq!(
            read(replica, operator, None, true, None).await?,
            vec![row(&alice, "integer:1"), row(&bob, "text:b")],
            "{name}"
        );
        let mut subscription = replica.subscribe(query(Some("text:"), true, None)?);
        subscription.poll(operator).await?;
        assert_eq!(spelled(subscription.results())?, vec![row(&bob, "text:b")]);
    }
    Ok(())
}

/// A cycle through an absence test that closes only through a read of
/// `x/v` declaring no type:
///
/// - `x/v:integer` from `x/n`, and from `x/m` unless `x/q`;
/// - `x/q` from `x/v` (no type) and `x/b`.
///
/// An integer rule feeds every read whose type admits its head: the
/// integer read, a float read (numbers being one band) and the read
/// declaring no type, through which `x/q` reads the rule negating it. A
/// rule of the cycle is set aside, the same one whichever order the rules
/// arrive in and whichever of those reads is made first.
async fn cycle_through_untyped_read_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let alice: Entity = "id:alice".parse()?;
    let base = rule(
        "x/v",
        "integer:",
        vec![premise("x/n", Some("integer:"), var("out"))],
        vec![],
    )?;
    let closing = rule(
        "x/q",
        "boolean:",
        vec![
            premise("x/v", None, var("seen")),
            premise("x/b", Some("boolean:"), var("out")),
        ],
        vec![],
    )?;
    let negating = rule(
        "x/v",
        "integer:",
        vec![premise("x/m", Some("integer:"), var("out"))],
        vec![premise("x/q", Some("boolean:"), serde_json::json!(true))],
    )?;

    let data = repo.branch("data").open().perform(operator).await?;
    data.transaction()
        .assert(the!("x/n").of(alice.clone()).is(1i64))
        .assert(the!("x/m").of(alice.clone()).is(9i64))
        .assert(the!("x/b").of(alice.clone()).is(true))
        .commit()
        .publish()
        .perform(operator)
        .await?;
    let first = repo.branch("first").open().perform(operator).await?;
    plant_all(&first, operator, &[&base, &closing]).await?;
    let second = repo.branch("second").open().perform(operator).await?;
    plant_all(&second, operator, &[&negating]).await?;

    let mut reports = Vec::new();
    for (index, read_first) in [Some("integer:"), Some("float:"), None, Some("boolean:")]
        .into_iter()
        .enumerate()
    {
        // Each read first on fresh replicas, in both orders of arrival.
        let one = repo
            .branch(format!("one-{index}").as_str())
            .open()
            .perform(operator)
            .await?;
        let other = repo
            .branch(format!("other-{index}").as_str())
            .open()
            .perform(operator)
            .await?;
        for (replica, order) in [(&one, [&first, &second]), (&other, [&second, &first])] {
            pull(replica, &data, operator).await?;
            for from in order {
                pull(replica, from, operator).await?;
            }
        }
        for (name, replica) in [("one", &one), ("other", &other)] {
            let first_read = match read_first {
                Some("boolean:") => {
                    read_of(replica, operator, "x/q", Some("boolean:"), true, None).await?
                }
                as_ => read(replica, operator, as_, true, None).await?,
            };
            let (quarantined, errors) = set_aside(replica, operator).await?;
            assert!(
                quarantined.len() == 1
                    && (quarantined[0] == negating.this() || quarantined[0] == closing.this()),
                "{name}, {read_first:?} first: a rule of the cycle is set aside: {quarantined:?}"
            );
            assert!(
                errors.len() == 1 && errors[0].1.starts_with("cycle: "),
                "{name}, {read_first:?} first: {errors:?}"
            );
            // What each read answers follows from the rule set aside.
            let negating_aside = quarantined[0] == negating.this();
            let (integers, floats, flags) = if negating_aside {
                (
                    vec![row(&alice, "integer:1")],
                    vec![row(&alice, "float:1")],
                    vec![row(&alice, "boolean:true")],
                )
            } else {
                (
                    vec![row(&alice, "integer:1"), row(&alice, "integer:9")],
                    vec![row(&alice, "float:1"), row(&alice, "float:9")],
                    vec![],
                )
            };
            let expected = match read_first {
                Some("integer:") | None => &integers,
                Some("float:") => &floats,
                _ => &flags,
            };
            assert_eq!(&first_read, expected, "{name}, {read_first:?} first");
            assert_eq!(
                read(replica, operator, Some("integer:"), true, None).await?,
                integers,
                "{name}, {read_first:?} first"
            );
            assert_eq!(
                read(replica, operator, Some("float:"), true, None).await?,
                floats,
                "{name}, {read_first:?} first"
            );
            assert_eq!(
                read(replica, operator, None, true, None).await?,
                integers,
                "{name}, {read_first:?} first"
            );
            assert_eq!(
                read_of(replica, operator, "x/q", Some("boolean:"), true, None).await?,
                flags,
                "{name}, {read_first:?} first"
            );
            reports.push((quarantined, errors));
        }
    }
    assert!(
        reports.windows(2).all(|pair| pair[0] == pair[1]),
        "every order and every first read set aside the same rule: {reports:?}"
    );
    Ok(())
}

/// A read of the concept `{ v: x/v typed as, l: x/l as text }` of any
/// entity, each answer spelled `<entity> <v> <l>`, sorted.
async fn read_pair<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
    as_: Option<&str>,
    many: bool,
) -> Result<Vec<String>> {
    let mut field = serde_json::json!({ "the": "x/v" });
    if let Some(as_) = as_ {
        field["as"] = serde_json::json!(as_);
    }
    if many {
        field["cardinality"] = serde_json::json!("many");
    }
    let predicate: ConceptDescriptor = serde_json::from_value(serde_json::json!({ "with": {
        "v": field,
        "l": { "the": "x/l", "as": "text:" }
    }}))?;
    let mut terms = Parameters::new();
    for name in ["this", "v", "l"] {
        terms.insert(name.to_string(), Term::<Any>::var(name));
    }
    let rows = branch
        .select(ConceptQuery { predicate, terms })
        .perform(operator)
        .try_vec()
        .await?;
    let mut spelled: Vec<String> = rows
        .iter()
        .map(|row| {
            let v = row.source().lookup(&Term::<Any>::var("v"))?.content()?;
            let l = row.source().lookup(&Term::<Any>::var("l"))?.content()?;
            Ok(format!(
                "{} {} {}",
                row.get::<Entity>("this")?,
                spell(&v),
                spell(&l)
            ))
        })
        .collect::<Result<_>>()?;
    spelled.sort();
    Ok(spelled)
}

/// A concept of two fields, one of them `x/v`, read beside an integer and
/// a text rule of `x/v`: the concept read under each type answers its
/// type's rule alone, through the selecting rule the concept is read
/// through (or the covering rule of the sole source it has), and a read
/// declaring no type answers both. A text rule arriving after the
/// integer one leaves the integer read of the concept as it was.
async fn concept_of_two_fields_scenario<S: PeerSpace>(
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
        .assert(the!("x/l").of(alice.clone()).is("A".to_string()))
        .commit()
        .publish()
        .perform(operator)
        .await?;
    plant(&branch, operator, &integer).await?;
    // The integer rule is the sole source of the integer read, and of
    // the read declaring no type.
    assert_eq!(
        read_pair(&branch, operator, Some("integer:"), false).await?,
        vec![format!("{alice} integer:1 text:A")]
    );
    assert_eq!(
        read_pair(&branch, operator, Some("text:"), false).await?,
        Vec::<String>::new(),
        "no rule concludes x/v as text yet, and nothing of it is stored"
    );
    assert_eq!(
        read_pair(&branch, operator, None, true).await?,
        vec![format!("{alice} integer:1 text:A")]
    );

    plant(&branch, operator, &text).await?;
    assert_eq!(
        read_pair(&branch, operator, Some("integer:"), false).await?,
        vec![format!("{alice} integer:1 text:A")],
        "the integer read of the concept does not see the text rule"
    );
    assert_eq!(
        read_pair(&branch, operator, Some("text:"), false).await?,
        vec![format!("{alice} text:one text:A")]
    );
    assert_eq!(
        read_pair(&branch, operator, Some("float:"), false).await?,
        vec![format!("{alice} float:1 text:A")],
        "a float read of the concept finds the integer rule, numbers being one band"
    );
    assert_eq!(
        read_pair(&branch, operator, None, true).await?,
        vec![
            format!("{alice} integer:1 text:A"),
            format!("{alice} text:one text:A")
        ],
        "a read declaring no type answers both rules"
    );
    let mut subscription = branch.subscribe({
        let predicate: ConceptDescriptor = serde_json::from_value(serde_json::json!({ "with": {
            "v": { "the": "x/v", "as": "text:" },
            "l": { "the": "x/l", "as": "text:" }
        }}))?;
        let mut terms = Parameters::new();
        for name in ["this", "v", "l"] {
            terms.insert(name.to_string(), Term::<Any>::var(name));
        }
        ConceptQuery { predicate, terms }
    });
    subscription.poll(operator).await?;
    assert_eq!(subscription.results().len(), 1);
    assert_eq!(set_aside(&branch, operator).await?, (vec![], vec![]));
    Ok(())
}

/// An integer rule and a float rule each conclude `x/v` of one entity,
/// the float rule's premise written later. A cardinality-one read elects
/// one value among them, as it elects one among stored numbers of every
/// number type, which share one cell: the integer read, the float read
/// and the read declaring no type elect the same candidate, the newest,
/// each reading it through its own type.
async fn number_election_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let alice: Entity = "id:alice".parse()?;
    let (integer, float) = (integer()?, float()?);
    let branch = repo.branch("main").open().perform(operator).await?;
    branch
        .transaction()
        .assert(the!("x/n").of(alice.clone()).is(1i64))
        .commit()
        .publish()
        .perform(operator)
        .await?;
    branch
        .transaction()
        .assert(the!("x/f").of(alice.clone()).is(2.5f64))
        .commit()
        .publish()
        .perform(operator)
        .await?;
    plant_all(&branch, operator, &[&integer, &float]).await?;

    assert_eq!(
        read(&branch, operator, Some("integer:"), false, Some(&alice)).await?,
        vec![row(&alice, "integer:2")],
        "the integer read elects the newest candidate, the float, through the integer view"
    );
    assert_eq!(
        read(&branch, operator, Some("float:"), false, Some(&alice)).await?,
        vec![row(&alice, "float:2.5")]
    );
    assert_eq!(
        read(&branch, operator, None, false, Some(&alice)).await?,
        vec![row(&alice, "float:2.5")],
        "the read declaring no type elects the same candidate"
    );
    assert_eq!(
        read(&branch, operator, Some("integer:"), true, Some(&alice)).await?,
        vec![row(&alice, "integer:1"), row(&alice, "integer:2")]
    );
    assert_eq!(set_aside(&branch, operator).await?, (vec![], vec![]));
    Ok(())
}

/// An integer rule derives `2` and a float rule `2.0` for one entity:
/// one number, as a stored `2` and a stored `2.0` are one fact of one
/// cell, numbers being one band keyed by their value. Every read, under
/// a number type or under none, every value or one, answers it once, as
/// it answers the two stored numbers once, so a value derived and the
/// same value stored are answered alike.
async fn same_number_twice_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let (alice, bob): (Entity, Entity) = ("id:alice".parse()?, "id:bob".parse()?);
    let (integer, float) = (integer()?, float()?);
    let branch = repo.branch("main").open().perform(operator).await?;
    branch
        .transaction()
        .assert(the!("x/n").of(alice.clone()).is(2i64))
        .assert(the!("x/f").of(alice.clone()).is(2.0f64))
        .commit()
        .publish()
        .perform(operator)
        .await?;
    branch
        .transaction()
        .assert(the!("x/v").of(bob.clone()).is(2i64))
        .commit()
        .publish()
        .perform(operator)
        .await?;
    branch
        .transaction()
        .assert(the!("x/v").of(bob.clone()).is(2.0f64))
        .commit()
        .publish()
        .perform(operator)
        .await?;
    plant_all(&branch, operator, &[&integer, &float]).await?;

    for many in [true, false] {
        for (as_, expected) in [("integer:", "integer:2"), ("float:", "float:2")] {
            for of in [&alice, &bob] {
                assert_eq!(
                    read(&branch, operator, Some(as_), many, Some(of)).await?,
                    vec![row(of, expected)],
                    "{of} under {as_}, many {many}: one number, answered once"
                );
            }
        }
        // A read declaring no type answers the number once, under the
        // type of whichever candidate it keeps.
        for of in [&alice, &bob] {
            let untyped = read(&branch, operator, None, many, Some(of)).await?;
            assert!(
                untyped.len() == 1
                    && ["integer:2", "natural:2", "float:2"]
                        .iter()
                        .any(|value| untyped[0] == row(of, value)),
                "{of} under no type, many {many}: {untyped:?}"
            );
        }
    }
    assert_eq!(set_aside(&branch, operator).await?, (vec![], vec![]));
    Ok(())
}

/// A recursion whose members read `x/v` as an integer, beside a float
/// rule of `x/v` the integer read admits (numbers being one band):
///
/// - `x/v:integer` from `x/n`, and from `y/w` (the recursion);
/// - `x/v:float` from `x/f`;
/// - `y/w` (no type) from `x/v:integer`.
///
/// The integer read sees the float rule's `2.5` through the integer view,
/// as `2`, inside the recursion as outside it: `y/w` reads `x/v` as an
/// integer, so it holds `2` for bob, never `2.5`. `y/w` and the integer
/// read answer the same on a replica without the rule closing the
/// recursion, where nothing is recursive, and on one with it.
async fn member_reads_its_type_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let (alice, bob): (Entity, Entity) = ("id:alice".parse()?, "id:bob".parse()?);
    let integer = rule(
        "x/v",
        "integer:",
        vec![premise("x/n", Some("integer:"), var("out"))],
        vec![],
    )?;
    let float = rule(
        "x/v",
        "float:",
        vec![premise("x/f", Some("float:"), var("out"))],
        vec![],
    )?;
    let forth = rule(
        "y/w",
        "",
        vec![premise("x/v", Some("integer:"), var("out"))],
        vec![],
    )?;
    let back = rule(
        "x/v",
        "integer:",
        vec![premise("y/w", None, var("out"))],
        vec![],
    )?;

    let data = repo.branch("data").open().perform(operator).await?;
    data.transaction()
        .assert(the!("x/n").of(alice.clone()).is(1i64))
        .assert(the!("x/f").of(bob.clone()).is(2.5f64))
        .commit()
        .publish()
        .perform(operator)
        .await?;
    let plain = repo.branch("plain").open().perform(operator).await?;
    let recursive = repo.branch("recursive").open().perform(operator).await?;
    for (replica, rules) in [
        (&plain, vec![&integer, &float, &forth]),
        (&recursive, vec![&integer, &float, &forth, &back]),
    ] {
        pull(replica, &data, operator).await?;
        plant_all(replica, operator, &rules).await?;
    }

    let integers = vec![row(&alice, "integer:1"), row(&bob, "integer:2")];
    let mut seen = Vec::new();
    for (name, replica) in [("plain", &plain), ("recursive", &recursive)] {
        let w = read_of(replica, operator, "y/w", None, true, None).await?;
        assert_eq!(w, integers, "{name}: y/w reads x/v as an integer");
        let v = read(replica, operator, Some("integer:"), true, None).await?;
        assert_eq!(v, integers, "{name}: x/v as an integer");
        // A float read sees every number rule of x/v: the rule closing the
        // recursion concludes bob's 2 as an integer, which it reads too.
        let floats = read(replica, operator, Some("float:"), true, None).await?;
        let expected = match name {
            "plain" => vec![row(&alice, "float:1"), row(&bob, "float:2.5")],
            _ => vec![
                row(&alice, "float:1"),
                row(&bob, "float:2"),
                row(&bob, "float:2.5"),
            ],
        };
        assert_eq!(floats, expected, "{name}: x/v as a float");
        let mut subscription = replica.subscribe(query_of("y/w", None, true, None)?);
        subscription.poll(operator).await?;
        assert_eq!(spelled(subscription.results())?, integers, "{name}");
        assert_eq!(
            set_aside(replica, operator).await?,
            (vec![], vec![]),
            "{name}"
        );
        seen.push((w, v));
    }
    assert_eq!(
        seen[0], seen[1],
        "recursive or not, y/w and x/v as an integer answer alike"
    );
    Ok(())
}

/// An attribute premise of `x/v`, its `is` term typed `integer` or
/// declaring no type.
fn attribute_premise(the: &str, typed: bool) -> serde_json::Value {
    let mut seen = serde_json::json!({ "?": { "name": "seen" } });
    if typed {
        seen["?"]["type"] = serde_json::json!({ "type": { "int": {} } });
    }
    serde_json::json!({
        "assert": { "the": { "symbol:": the }, "cardinality": "many" },
        "where": { "of": var("this"), "is": seen }
    })
}

/// The program of `no_cycle_across_types_scenario`, with the rule of
/// `x/q` reading `x/v` through an attribute premise instead of a concept
/// premise typed `integer`:
///
/// - `x/v:text` from `x/s`, unless `x/q`;
/// - `x/q` from `x/v` (an attribute premise, its `is` term typed
///   `integer` or not) and `x/b`;
/// - `x/v:integer` from `x/n`.
///
/// An attribute premise reads its relation under no type: it evaluates
/// the rules of every type of `x/v`, the text rule among them, and only
/// then keeps what its term admits. So it depends on the text rule, and
/// the cycle through `unless x/q` is real as evaluation stands: a rule of
/// it is set aside and reported as a cycle, whichever order the rules
/// arrive in. Pinned as it stands, beside the concept-premise program,
/// where nothing is set aside.
async fn attribute_premise_cycle_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let alice: Entity = "id:alice".parse()?;
    let data = repo.branch("data").open().perform(operator).await?;
    data.transaction()
        .assert(the!("x/s").of(alice.clone()).is("a".to_string()))
        .assert(the!("x/n").of(alice.clone()).is(1i64))
        .assert(the!("x/b").of(alice.clone()).is(true))
        .commit()
        .publish()
        .perform(operator)
        .await?;
    for typed in [true, false] {
        let negating = rule(
            "x/v",
            "text:",
            vec![premise("x/s", Some("text:"), var("out"))],
            vec![premise("x/q", Some("boolean:"), serde_json::json!(true))],
        )?;
        let closing = rule(
            "x/q",
            "boolean:",
            vec![
                attribute_premise("x/v", typed),
                premise("x/b", Some("boolean:"), var("out")),
            ],
            vec![],
        )?;
        let base = rule(
            "x/v",
            "integer:",
            vec![premise("x/n", Some("integer:"), var("out"))],
            vec![],
        )?;
        let first = repo
            .branch(format!("first-{typed}").as_str())
            .open()
            .perform(operator)
            .await?;
        plant_all(&first, operator, &[&negating]).await?;
        let second = repo
            .branch(format!("second-{typed}").as_str())
            .open()
            .perform(operator)
            .await?;
        plant_all(&second, operator, &[&closing, &base]).await?;
        let one = repo
            .branch(format!("one-{typed}").as_str())
            .open()
            .perform(operator)
            .await?;
        let other = repo
            .branch(format!("other-{typed}").as_str())
            .open()
            .perform(operator)
            .await?;
        for (replica, order) in [(&one, [&first, &second]), (&other, [&second, &first])] {
            pull(replica, &data, operator).await?;
            for from in order {
                pull(replica, from, operator).await?;
            }
        }
        let mut reports = Vec::new();
        for (name, replica) in [("one", &one), ("other", &other)] {
            let (quarantined, errors) = set_aside(replica, operator).await?;
            assert!(
                quarantined.len() == 1
                    && (quarantined[0] == negating.this() || quarantined[0] == closing.this()),
                "{name}, typed {typed}: the attribute premise reads every type, so the \
                 cycle is reported: {quarantined:?}"
            );
            assert!(
                errors.len() == 1 && errors[0].1.starts_with("cycle: "),
                "{name}, typed {typed}: {errors:?}"
            );
            assert_eq!(
                read(replica, operator, Some("integer:"), true, None).await?,
                vec![row(&alice, "integer:1")],
                "{name}, typed {typed}: the integer rule is no rule of the cycle"
            );
            reports.push((quarantined, errors));
        }
        assert_eq!(reports[0], reports[1], "typed {typed}: both orders alike");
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
            async fn it_feeds_a_recursion_from_a_rule_of_another_type_it_reads()
            -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                recursion_beside_type_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_sets_aside_a_cycle_of_another_type_reached_from_a_typed_read()
            -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                cycle_behind_type_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_sets_nothing_aside_where_two_types_of_a_relation_make_no_cycle()
            -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                no_cycle_across_types_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_sets_aside_a_cycle_closed_through_an_untyped_read_whichever_read_comes_first()
            -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                cycle_through_untyped_read_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_reads_a_concept_of_two_fields_through_the_rules_of_its_type()
            -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                concept_of_two_fields_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_elects_one_candidate_among_an_integer_and_a_float_rule_under_every_read()
            -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                number_election_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_reads_one_number_derived_as_an_integer_and_as_a_float_as_one()
            -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                same_number_twice_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_reads_a_float_rule_through_an_integer_read_inside_a_recursion_as_outside()
            -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                member_reads_its_type_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_reports_a_cycle_through_an_attribute_premise_reading_every_type()
            -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                attribute_premise_cycle_scenario(&session, &peer).await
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
