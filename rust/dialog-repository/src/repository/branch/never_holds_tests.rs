//! Rules a peer stored that this release's notation refuses where they are
//! written, since they can never do what they say (#1849, #1274): one whose
//! premises tie a variable to two values, one whose `unless` asks for a value
//! of another type, and one whose `coalesce` has nothing to fall back to. Each is
//! held, is no error, and changes no other answer: the first never fires, the
//! second leaves out at most what holds the value all the same, and the third
//! answers for each that needs no fallback.
//! `dialog.rule/warning` (#1228) tells the last two, and a claim declared
//! again under another type moves what it tells of the second.

use anyhow::Result;
use dialog_corpus::{Changes, Entity, Statement as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::concept::query::ConceptQuery;
use dialog_query::query::Output as _;
use dialog_query::{
    AttributeDescriptor, Cardinality, ConceptConclusion, DeductiveRule, InductiveRule, Parameters,
    Term, Type,
};
use serde_json::json;
use std::iter::once;

use crate::Subscription;
#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};

use super::rule_layer_tests::rule_facts;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// The premises of a rule: `doc/title` read as `?text`, and `beside`.
fn when(beside: &[serde_json::Value]) -> Vec<serde_json::Value> {
    let title = json!({
        "assert": { "with": { "title": { "the": "doc/title", "as": "text:" } } },
        "where": {
            "this": { "?": { "name": "this" } },
            "title": { "?": { "name": "text" } }
        }
    });
    once(title).chain(beside.iter().cloned()).collect()
}

/// `?name` tied to `is`.
fn tie(name: &str, is: serde_json::Value) -> serde_json::Value {
    json!({ "assert": "==", "where": { "this": { "?": { "name": name } }, "is": is } })
}

/// A read of `attribute` of every subject, as `?text`.
fn texts_of(attribute: &str) -> Result<ConceptQuery> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("text".into(), Term::var("text"));
    Ok(ConceptQuery {
        predicate: serde_json::from_value(json!({ "with": {
            "text": { "the": attribute, "as": "text:" }
        }}))?,
        terms,
    })
}

/// Each subject and text of `rows`, sorted.
fn said(rows: &[ConceptConclusion]) -> Vec<(Entity, String)> {
    let mut said: Vec<_> = rows
        .iter()
        .filter_map(|row| match row.source().value_of("text")? {
            Value::String(text) => Some((row.entity().clone(), text.clone())),
            _ => None,
        })
        .collect();
    said.sort();
    said
}

/// What a read of `attribute` answers on `branch`: each subject and text.
async fn texts<S: PeerSpace>(
    branch: &crate::Branch,
    session: &Peer<S, Session>,
    attribute: &str,
) -> Result<Vec<(Entity, String)>> {
    let query = branch.query();
    let read = query.select(texts_of(attribute)?);
    Ok(said(&read.perform(session).try_vec().await?))
}

/// What `live`, a subscription to the warnings of `branch`, holds once it is
/// polled, which a read asked anew answers too.
async fn warned<S: PeerSpace>(
    live: &mut Subscription<ConceptQuery>,
    branch: &crate::Branch,
    session: &Peer<S, Session>,
) -> Result<Vec<(Entity, String)>> {
    live.poll(session).await?;
    let told = texts(branch, session, "dialog.rule/warning").await?;
    assert_eq!(said(live.results()), told, "a subscription follows");
    Ok(told)
}

/// `of`'s title, `is`, committed on `branch`.
async fn entitled<S: PeerSpace>(
    branch: &crate::Branch,
    session: &Peer<S, Session>,
    of: &str,
    is: &str,
) -> Result<()> {
    let title = dialog_query::the!("doc/title")
        .of(of.parse::<Entity>()?)
        .is(is.to_owned());
    branch
        .transaction()
        .assert(title)
        .commit()
        .publish()
        .perform(session)
        .await?;
    Ok(())
}

async fn never_holds_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let contradicted = [tie("k", json!(1)), tie("k", json!(2))];
    let write = |attribute: &str| json!({ "with": { "text": { "the": attribute, "as": "text:", "in": "memory:" } } });
    let effect = |attribute: &str, beside: &[serde_json::Value]| -> Result<InductiveRule> {
        Ok(serde_json::from_value(
            json!({ "assert!": write(attribute), "when": when(beside) }),
        )?)
    };
    let never = effect("mail/never", &contradicted)?;
    let always = effect("mail/always", &[])?;
    // An `unless` of an integer that is `3.5`, tied to it and written in it,
    // and of the count of `4`, which is no entity.
    let without = |attribute: &str,
                   beside: &[serde_json::Value],
                   terms: serde_json::Value|
     -> Result<DeductiveRule> {
        Ok(serde_json::from_value(json!({
            "deduce": { "with": { "text": { "the": attribute, "as": "text:" } } },
            "when": when(beside),
            "unless": [{
                "assert": { "with": { "n": { "the": "doc/count", "as": "integer:" } } },
                "where": terms
            }]
        }))?)
    };
    let (this, k) = (
        json!({ "?": { "name": "this" } }),
        json!({ "?": { "name": "k" } }),
    );
    let concluded = without(
        "mail/unread",
        &[tie("k", json!(3.5))],
        json!({ "this": this, "n": k }),
    )?;
    let through = without(
        "mail/through",
        &[
            tie("j", json!(3.5)),
            tie("k", json!({ "?": { "name": "j" } })),
        ],
        json!({ "this": this, "n": k }),
    )?;
    let written = without("mail/written", &[], json!({ "this": this, "n": 3.5 }))?;
    let subject = without(
        "mail/subject",
        &[tie("k", json!(4))],
        json!({ "this": k, "n": { "?": {} } }),
    )?;
    // One that may match, `4.0` of an integer, is told nothing of.
    let matching = without(
        "mail/matching",
        &[tie("k", json!(4.0))],
        json!({ "this": this, "n": k }),
    )?;
    let mistyped = [
        ("mail/unread", &concluded),
        ("mail/through", &through),
        ("mail/written", &written),
        ("mail/subject", &subject),
    ];

    let repo = test_repo(session, peer).await;
    let local = repo.branch("main").open().perform(session).await?;
    entitled(&local, session, "doc:1", "hello").await?;
    let remote = repo.branch("remote").open().perform(session).await?;
    let mut changes = Changes::new();
    (&never).assert(&mut changes);
    (&always).assert(&mut changes);
    for (_, rule) in mistyped {
        rule.assert(&mut changes);
    }
    (&matching).assert(&mut changes);
    arrive(&remote, session, changes).await?;
    let mut live = local.subscribe(texts_of("dialog.rule/warning")?);
    assert_eq!(warned(&mut live, &local, session).await?, Vec::new());
    local
        .pull(crate::Download::MinimalRanges)
        .from(&remote)
        .perform(session)
        .await?;

    let local = repo.branch("main").open().perform(session).await?;
    entitled(&local, session, "doc:2", "there").await?;
    let titled = |titles: &[(&str, &str)]| -> Result<Vec<(Entity, String)>> {
        titles
            .iter()
            .map(|(of, is)| Ok((of.parse::<Entity>()?, is.to_string())))
            .collect()
    };
    let read = async |attribute: &str| -> Result<Vec<(Entity, String)>> {
        let mut read = texts(&local, session, attribute).await?;
        read.sort();
        Ok(read)
    };
    let both = titled(&[("doc:1", "hello"), ("doc:2", "there")])?;
    for rule in [never.this(), concluded.this()] {
        assert!(
            !rule_facts(&local, session, &rule).await?.is_empty(),
            "the peer's rule is held"
        );
    }
    for diagnostic in [
        "dialog.rule/invalid",
        "dialog.rule/error",
        "dialog.rule/quarantined",
    ] {
        assert_eq!(read(diagnostic).await?, Vec::new(), "{diagnostic}");
    }
    assert_eq!(read("doc/title").await?, both, "the commit lands");
    assert_eq!(read("mail/never").await?, Vec::new(), "it never fires");
    assert!(
        read("mail/always").await?.contains(&both[1]),
        "the effect beside it fires"
    );
    for (attribute, _) in mistyped {
        assert_eq!(
            read(attribute).await?,
            both,
            "{attribute}: nothing holds a `3.5` yet"
        );
    }
    assert_eq!(read("mail/matching").await?, both);
    // A `3.5` stored all the same is found by one of them, the one it is
    // written in: read as an integer it is 3, which the ties compare (#1592).
    // All four are told of as before, since the warning does not say what a
    // rule leaves out.
    let count = dialog_query::the!("doc/count")
        .of("doc:2".parse::<Entity>()?)
        .is(3.5);
    let mut changes = Changes::new();
    count.assert(&mut changes);
    arrive(&local, session, changes).await?;
    let mut left = Vec::new();
    for (attribute, _) in mistyped {
        left.push((attribute, read(attribute).await?.len()));
    }
    let expected = [
        ("mail/unread", 2),
        ("mail/through", 2),
        ("mail/written", 1),
        ("mail/subject", 2),
    ];
    assert_eq!(left, expected);
    assert_eq!(read("mail/written").await?, both[..1]);
    let told = warned(&mut live, &local, session).await?;
    let mut expected: Vec<Entity> = mistyped.iter().map(|(_, rule)| rule.this()).collect();
    expected.sort();
    let rules: Vec<Entity> = told.iter().map(|(rule, _)| rule.clone()).collect();
    assert_eq!(rules, expected, "{told:?}");
    for (rule, why) in told {
        let says = match rule == subject.this() {
            true => "mistyped: `unless` asks for doc/count of 4, which is no entity",
            false => "mistyped: `unless` asks for doc/count with 3.5, which is no integer",
        };
        assert_eq!(why, says);
    }
    Ok(())
}

/// A claim declared again under a type that has no `3.5` makes the `unless` of
/// a rule accepted before ask for a value of another type: it is told, and the
/// rule answers as it says, leaving out the `3.5` stored before. While a claim
/// that holds one stands too, it is not told.
async fn retyped_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let ratio = |kind: Type| {
        AttributeDescriptor::new(
            dialog_query::the!("doc/ratio"),
            "",
            Cardinality::One,
            Some(kind),
        )
    };
    let rule: DeductiveRule = serde_json::from_value(json!({
        "deduce": { "with": { "text": { "the": "mail/uneven", "as": "text:" } } },
        "when": when(&[tie("k", json!(3.5))]),
        "unless": [{
            "assert": { "with": { "n": { "the": "doc/ratio", "as": "float:" } } },
            "where": { "this": { "?": { "name": "this" } }, "n": { "?": { "name": "k" } } }
        }]
    }))?;
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    entitled(&branch, session, "doc:1", "hello").await?;
    entitled(&branch, session, "doc:2", "there").await?;
    let stored = dialog_query::the!("doc/ratio")
        .of("doc:2".parse::<Entity>()?)
        .is(3.5);
    branch
        .transaction()
        .assert(stored)
        .commit()
        .publish()
        .perform(session)
        .await?;
    let hello = vec![("doc:1".parse::<Entity>()?, "hello".to_string())];
    let mut live = branch.subscribe(texts_of("dialog.rule/warning")?);
    branch
        .transaction()
        .declare(&ratio(Type::Float))?
        .assert(&rule)
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert_eq!(warned(&mut live, &branch, session).await?, Vec::new());

    branch
        .transaction()
        .declare(&ratio(Type::SignedInt))?
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert_eq!(
        warned(&mut live, &branch, session).await?,
        Vec::new(),
        "a float may still be there"
    );

    branch
        .transaction()
        .revoke(&ratio(Type::Float))?
        .commit()
        .publish()
        .perform(session)
        .await?;
    let told = warned(&mut live, &branch, session).await?;
    assert!(
        matches!(told.as_slice(), [(of, why)] if *of == rule.this()
            && why == "mistyped: `unless` asks for doc/ratio with 3.5, which is no integer"),
        "{told:?}"
    );
    assert_eq!(texts(&branch, session, "mail/uneven").await?, hello);

    // Declared as a float again, it can match again.
    branch
        .transaction()
        .declare(&ratio(Type::Float))?
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert_eq!(warned(&mut live, &branch, session).await?, Vec::new());
    for diagnostic in ["dialog.rule/invalid", "dialog.rule/error"] {
        assert_eq!(texts(&branch, session, diagnostic).await?, Vec::new());
    }
    Ok(())
}

/// A `coalesce` that falls back to its own source, by name or through an
/// equality, or to a blank, leaves out each row whose source has no value. A
/// rule of one that a peer wrote is told and answers so, and one that falls
/// back to a value is not told.
async fn fallback_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let var = |name: &str| json!({ "?": { "name": name } });
    let rule = |attribute: &str,
                beside: &[serde_json::Value],
                fallback: serde_json::Value|
     -> Result<DeductiveRule> {
        let read = json!({
            "assert": { "with": {
                "title": { "the": "doc/title", "as": "text:" },
                "nick": { "the": "doc/nick", "as": "text:", "optional": true }
            } },
            "where": { "this": var("this"), "title": var("title"), "nick": var("nick") }
        });
        let named = json!({
            "assert": "coalesce",
            "where": { "source": var("nick"), "fallback": fallback, "is": var("text") }
        });
        let premises: Vec<_> = once(read)
            .chain(beside.iter().cloned())
            .chain(once(named))
            .collect();
        Ok(serde_json::from_value(json!({
            "deduce": { "with": { "text": { "the": attribute, "as": "text:" } } },
            "when": premises
        }))?)
    };
    let own = rule("mail/own", &[], var("nick"))?;
    let tied = rule("mail/tied", &[tie("other", var("nick"))], var("other"))?;
    let blank = rule("mail/blank", &[], json!({ "?": {} }))?;
    let titled = rule("mail/titled", &[], var("title"))?;
    let written = rule("mail/written", &[], json!("none"))?;

    let repo = test_repo(session, peer).await;
    let local = repo.branch("main").open().perform(session).await?;
    entitled(&local, session, "doc:1", "hello").await?;
    entitled(&local, session, "doc:2", "there").await?;
    let nick = dialog_query::the!("doc/nick")
        .of("doc:1".parse::<Entity>()?)
        .is("hi".to_owned());
    let transaction = local.transaction().assert(nick);
    transaction.commit().publish().perform(session).await?;
    let remote = repo.branch("remote").open().perform(session).await?;
    let mut changes = Changes::new();
    for rule in [&own, &tied, &blank, &titled, &written] {
        rule.assert(&mut changes);
    }
    arrive(&remote, session, changes).await?;
    let mut live = local.subscribe(texts_of("dialog.rule/warning")?);
    assert_eq!(warned(&mut live, &local, session).await?, Vec::new());
    local
        .pull(crate::Download::MinimalRanges)
        .from(&remote)
        .perform(session)
        .await?;

    let (one, two) = ("doc:1".parse::<Entity>()?, "doc:2".parse::<Entity>()?);
    let hi = (one, "hi".to_string());
    for (attribute, second) in [
        ("mail/own", None),
        ("mail/tied", None),
        ("mail/blank", None),
        ("mail/titled", Some("there")),
        ("mail/written", Some("none")),
    ] {
        let second = second.map(|text| (two.clone(), text.to_string()));
        let expected: Vec<_> = once(hi.clone()).chain(second).collect();
        let answered = texts(&local, session, attribute).await?;
        assert_eq!(answered, expected, "{attribute}");
    }
    let says = |fallback: &str| {
        format!(
            "no-fallback: `coalesce` of doc/nick falls back to {fallback}, \
             so it leaves out each row whose source has no value"
        )
    };
    let mut expected = vec![
        (own.this(), says("its own source")),
        (tied.this(), says("its own source")),
        (blank.this(), says("a blank")),
    ];
    expected.sort();
    assert_eq!(warned(&mut live, &local, session).await?, expected);
    for diagnostic in [
        "dialog.rule/invalid",
        "dialog.rule/error",
        "dialog.rule/quarantined",
    ] {
        let told = texts(&local, session, diagnostic).await?;
        assert_eq!(told, Vec::new(), "{diagnostic}");
    }
    Ok(())
}

#[dialog_common::test]
async fn it_warns_of_a_fallback_of_no_value_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    fallback_scenario(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_warns_of_a_fallback_of_no_value_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    fallback_scenario(&session, &peer).await
}

#[dialog_common::test]
async fn it_warns_of_a_claim_retyped_under_a_rule_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    retyped_scenario(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_warns_of_a_claim_retyped_under_a_rule_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    retyped_scenario(&session, &peer).await
}

#[dialog_common::test]
async fn it_holds_a_peers_rule_that_can_never_hold_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    never_holds_scenario(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_holds_a_peers_rule_that_can_never_hold_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    never_holds_scenario(&session, &peer).await
}
