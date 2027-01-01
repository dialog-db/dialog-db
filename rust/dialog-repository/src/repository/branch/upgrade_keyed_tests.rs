//! `Branch::migrate` carries the rules and effects 0.5.0 stored over a
//! whole keyed collection (#2453). Before, one that held several values to
//! an entry was left as no rule, and what it derived was gone. Each branch is
//! compared with one where the same rules were written by this release.
//!
//! Run on the volatile and the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context as _, Result, ensure};
use dialog_corpus::{Cardinality, Changes, Entity, Selector, Statement as _, Update as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::migration::Unmapped;
use dialog_query::query::{Output as _, PremiseQuery, PremiseRow};
use dialog_query::rule::{DeductiveRuleDescriptor, InductiveRuleDescriptor};
use dialog_query::{Premise, Proposition};
use futures_util::StreamExt as _;
use serde_json::{Value as Json, json};

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};
use crate::rules::source_attr;
use crate::{Branch, RulesUpgraded};

/// Entities the rules stood under: not their identities here.
const BEFORE: [&str; 2] = [
    "rule:11111111111111111111111111111111",
    "rule:11111111111111111111111111111112",
];

// Bodies 0.5.0 stored, from the forms captured of it
// (`dialog-query/src/migration/fixtures`).

/// `dictionary, many, concluded`: [`concludes`].
const CONCLUDES: &str = "a26472756c65a2647768656e82a2657768657265a2622330a1613fa1646e616d65627e316474686973a1613fa1646e616d65647468697366617373657274a16477697468a1622330a16374686563782f76a2657768657265a2622330a1613fa1646e616d65667e312f6b65796474686973a1613fa1646e616d65647468697366617373657274a16477697468a1622330a262617365746578743a6374686563782f6b66646564756365a16477697468a1627e31a362617365746578743a63746865a2656b657965646a64696374696f6e61727966646f6d61696e636b2e64647069636b64616c6c3a66666f726d617403";
/// `dictionary, many, read`: [`reads`].
const READS: &str = "a26472756c65a2647768656e81a2657768657265a2622330a2626973a1613fa1646e616d65627e3163746865a1613fa1646e616d65627e306474686973a1613fa1646e616d65647468697366617373657274a16477697468a1622330a362617365746578743a63746865a2656b657965646a64696374696f6e61727966646f6d61696e636b2e64647069636b64616c6c3a66646564756365a16477697468a1627e31a16374686564782f746f66666f726d617403";
/// `dictionary, many, read by an effect`: [`copies`].
const COPIES: &str = "a26472756c65a2647768656e81a2657768657265a2622330a2626973a1613fa1646e616d65627e3163746865a1613fa1646e616d65627e306474686973a1613fa1646e616d65647468697366617373657274a16477697468a1622330a362617365746578743a63746865a2656b657965646a64696374696f6e61727966646f6d61696e636b2e64647069636b64616c6c3a6761737365727421a16477697468a1627e31a16374686564782f746f66666f726d617403";
/// `dictionary, max, read`: [`READS`] under `max`.
const READS_MAX: &str = "a26472756c65a2647768656e81a2657768657265a2622330a2626973a1613fa1646e616d65627e3163746865a1613fa1646e616d65627e306474686973a1613fa1646e616d65647468697366617373657274a16477697468a1622330a362617365746578743a63746865a2656b657965646a64696374696f6e61727966646f6d61696e636b2e64647069636b646d61783a66646564756365a16477697468a1627e31a16374686564782f746f66666f726d617403";

/// `dictionary, max, concluded`: [`CONCLUDES`] under `max`.
const CONCLUDES_MAX: &str = "a26472756c65a2647768656e82a2657768657265a2622330a1613fa1646e616d65627e306474686973a1613fa1646e616d65647468697366617373657274a16477697468a1622330a16374686563782f76a2657768657265a2622330a1613fa1646e616d65667e302f6b65796474686973a1613fa1646e616d65647468697366617373657274a16477697468a1622330a262617365746578743a6374686563782f6b66646564756365a16477697468a1627e30a362617365746578743a63746865a2656b657965646a64696374696f6e61727966646f6d61696e636b2e64647069636b646d61783a66666f726d617403";
/// `chain, no pick, read`: `x/to` from `x/a`, or `x/b` where it has none.
const READS_CHAIN: &str = "a26472756c65a2647768656e81a2657768657265a2622330a1613fa1646e616d65627e306474686973a1613fa1646e616d65647468697366617373657274a16477697468a1622330a262617365746578743a637468658263782f6163782f6266646564756365a16477697468a1627e30a16374686564782f746f66666f726d617403";
/// `relation, in any layer, concluded`: concludes in a layer a premise binds.
const CONCLUDES_IN: &str = "a26472756c65a2647768656e82a2657768657265a2622330a1613fa1646e616d65627e306474686973a1613fa1646e616d65647468697366617373657274a16477697468a1622330a16374686563782f76a2657768657265a2622330a1613fa1646e616d65627e316474686973a1613fa1646e616d65647468697366617373657274a16477697468a1622330a262617367656e746974793a6374686563782f6c66646564756365a16477697468a1627e30a362617365746578743a62696ea1613fa2646e616d65616c6474797065a1697072696d6974697665a1646269747318406374686563782f6166666f726d617403";
/// `variable typed maybe`: concludes `x/to` of a value that may be missing.
const MAYBE: &str = "a26472756c65a2647768656e81a2657768657265a2622330a1613fa2646e616d65627e306474797065a1697072696d6974697665a164626974731902016474686973a1613fa1646e616d65647468697366617373657274a16477697468a1622330a16374686563782f6166646564756365a16477697468a1627e30a16374686564782f746f66666f726d617403";

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn collection() -> Json {
    json!({ "with": { "v": {
        "the": { "domain": "k.d", "keyed": "dictionary" },
        "as": "text:",
        "cardinality": "many"
    } } })
}

fn relation(the: &str) -> Json {
    json!({ "with": { "v": { "the": the } } })
}

fn entry() -> Json {
    json!({ "this": var("this"), "v": { "the": var("k"), "is": var("v") } })
}

/// The entry of `k.d` at the key `x/k`, from `x/v`.
fn concludes() -> Json {
    let text = json!({ "with": { "v": { "the": "x/k", "as": "text:" } } });
    json!({ "deduce": collection(), "when": [
        { "assert": relation("x/v"), "where": { "this": var("this"), "v": var("v") } },
        { "assert": text, "where": { "this": var("this"), "v": var("v/key") } }
    ] })
}

/// `x/to`, from every entry of `k.d`.
fn reads() -> Json {
    json!({ "deduce": relation("x/to"), "when": [{ "assert": collection(), "where": entry() }] })
}

/// [`reads`], as an effect.
fn copies() -> Json {
    json!({ "assert!": relation("x/to"), "when": [{ "assert": collection(), "where": entry() }] })
}

fn bytes(hex: &str) -> Result<Vec<u8>> {
    (0..hex.len())
        .step_by(2)
        .map(|at| Ok(u8::from_str_radix(&hex[at..at + 2], 16)?))
        .collect()
}

/// `bodies`, as a replica of 0.5.0 left them, each under an entity of its own.
fn stored(bodies: &[&str]) -> Result<Changes> {
    let mut changes = Changes::new();
    for (before, body) in BEFORE.iter().zip(bodies) {
        let body = Value::Bytes(bytes(body)?);
        changes.associate(source_attr(), before.parse()?, body, Cardinality::Many);
    }
    Ok(changes)
}

/// `rules`, as this release writes them.
fn written(rules: Vec<Json>) -> Result<Changes> {
    let mut changes = Changes::new();
    for rule in rules {
        if rule.get("deduce").is_some() {
            let rule: DeductiveRuleDescriptor = serde_json::from_value(rule)?;
            rule.compile()?.assert(&mut changes);
        } else {
            let rule: InductiveRuleDescriptor = serde_json::from_value(rule)?;
            rule.compile()?.assert(&mut changes);
        }
    }
    Ok(changes)
}

async fn commit<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    facts: &[(&str, &str, &str)],
) -> Result<()> {
    let mut changes = Changes::new();
    for (the, of, is) in facts {
        let is = Value::String((*is).into());
        changes.associate(the.parse()?, of.parse()?, is, Cardinality::Many);
    }
    let commit = branch.transaction().assert(changes).commit().publish();
    commit.perform(session).await?;
    Ok(())
}

/// The entries of `k.d` and the values of `x/to`, each sorted.
async fn answers<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
) -> Result<[Vec<String>; 2]> {
    let mut answers = [vec![], vec![]];
    let to = json!({ "with": { "v": { "the": "x/to", "cardinality": "many" } } });
    let bound = json!({ "this": var("this"), "v": var("v") });
    for (at, (concept, terms, names)) in [
        (collection(), entry(), vec!["this", "k", "v"]),
        (to, bound, vec!["this", "v"]),
    ]
    .into_iter()
    .enumerate()
    {
        let read = json!({ "assert": concept, "where": terms });
        let premise = Premise::Assert(serde_json::from_value::<Proposition>(read)?);
        let query = PremiseQuery::new(vec![premise], names.iter().copied())?;
        let source = branch.query();
        let rows: Vec<PremiseRow> = source.select(query).perform(session).try_vec().await?;
        let row = |row: &PremiseRow| {
            let of = names.iter().map(|name| format!("{:?}", row.get(name)));
            of.collect::<Vec<_>>().join(" ")
        };
        answers[at] = rows.iter().map(row).collect();
        answers[at].sort();
    }
    Ok(answers)
}

async fn upgrade<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
) -> Result<RulesUpgraded> {
    branch.refresh(session).await?;
    let upgraded = branch.migrate().perform(session).await?.rules;
    branch.refresh(session).await?;
    Ok(upgraded)
}

async fn carried<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let held = [
        ("x/v", "id:alice", "one"),
        ("x/k", "id:alice", "c"),
        ("k.d/own", "id:alice", "held"),
    ];
    let later = [
        ("x/v", "id:bob", "two"),
        ("x/k", "id:bob", "d"),
        ("k.d/own", "id:bob", "later"),
    ];
    // What the effect wrote for alice when 0.5.0 saved her entry.
    let copied = [("x/to", "id:alice", "held")];
    // The entries, and the values of `x/to` once alice's facts stand and
    // once bob's do too.
    for (bodies, rules, entries, values) in [
        (
            vec![CONCLUDES, READS],
            vec![concludes(), reads()],
            [2, 4],
            [2, 4],
        ),
        // A head concludes every value, whatever it picks.
        (
            vec![CONCLUDES_MAX, READS],
            vec![concludes(), reads()],
            [2, 4],
            [2, 4],
        ),
        (vec![COPIES], vec![copies()], [1, 2], [1, 2]),
    ] {
        let repo = test_repo(session, peer).await;
        let old = repo.branch("old").open().perform(session).await?;
        let new = repo.branch("new").open().perform(session).await?;
        commit(&old, session, &held).await?;
        commit(&new, session, &held).await?;
        if bodies == [COPIES] {
            // What the effect wrote as 0.5.0 ran it: the migration runs no
            // rule for what was there before.
            commit(&old, session, &copied).await?;
        }
        arrive(&old, session, stored(&bodies)?).await?;
        arrive(&new, session, written(rules)?).await?;
        new.refresh(session).await?;

        let upgraded = upgrade(&old, session).await?;
        ensure!(upgraded.reinstalled.len() == bodies.len(), "{upgraded:?}");
        ensure!(upgraded.undecodable.is_empty(), "{upgraded:?}");
        // On the new branch the effect fires for what stands, at the next
        // commit. On both it fires for what comes.
        let note = [("plain/note", "id:note", "read by no rule")];
        for (at, facts) in [&note[..], &later[..]].into_iter().enumerate() {
            commit(&old, session, facts).await?;
            commit(&new, session, facts).await?;
            let found = answers(&old, session).await?;
            let counts = [found[0].len(), found[1].len()];
            assert_eq!(counts, [entries[at], values[at]], "{found:?}");
            assert_eq!(found, answers(&new, session).await?);
        }
        let again = upgrade(&old, session).await?;
        ensure!(again.reinstalled.is_empty(), "moved again: {again:?}");
        ensure!(again.rewritten.is_empty(), "rewritten again: {again:?}");
    }
    Ok(())
}

/// A carried rule goes on reading every layer, as 0.5.0 read it, with nothing
/// for its author to do: what is only in the session, a relation's value or an
/// entry, is found as what is stored is. The notation's own reads of
/// `:memory` alone do not change that.
async fn every_layer<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    commit(&branch, session, &[("x/v", "id:alice", "one")]).await?;
    arrive(&branch, session, stored(&[CONCLUDES, READS])?).await?;
    let upgraded = upgrade(&branch, session).await?;
    assert_eq!(upgraded.reinstalled.len(), 2, "{upgraded:?}");
    let none: [Vec<String>; 2] = Default::default();
    assert_eq!(answers(&branch, session).await?, none);

    // The key of alice's entry, and an entry of bob's, in the session alone.
    let mut held = Changes::new();
    for (the, of, is) in [("x/k", "id:alice", "c"), ("k.d/own", "id:bob", "held")] {
        let is = Value::String(is.into());
        held.associate(the.parse()?, of.parse()?, is, Cardinality::Many);
    }
    branch.overlay().apply(held)?;
    let [entries, values] = answers(&branch, session).await?;
    assert_eq!(
        (entries.len(), values.len()),
        (2, 2),
        "{entries:?} {values:?}"
    );
    Ok(())
}

/// Everything stored of the rule stored first, its body among it.
async fn kept<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
) -> Result<Vec<(String, Value)>> {
    let of: Entity = BEFORE[0].parse()?;
    let stream = branch.claims().select(Selector::new().of(of));
    let held: Vec<_> = stream.perform(session).await?.collect().await;
    let mut facts = Vec::new();
    for fact in held {
        let fact = fact?.to_owned()?;
        facts.push((fact.the.to_string(), fact.is));
    }
    facts.sort_by_key(|(the, is)| (the.clone(), format!("{is:?}")));
    Ok(facts)
}

/// What `dialog.rule/error` says of the rule stored first.
async fn said<S: PeerSpace>(branch: &Branch, session: &Peer<S, Session>) -> Result<Vec<String>> {
    let read = json!({
        "assert": { "with": { "v": { "the": "dialog.rule/error", "as": "text:" } } },
        "where": { "this": { "entity:": BEFORE[0] }, "v": var("v") }
    });
    let premise = Premise::Assert(serde_json::from_value::<Proposition>(read)?);
    let query = PremiseQuery::new(vec![premise], ["v"])?;
    let source = branch.query();
    let rows: Vec<PremiseRow> = source.select(query).perform(session).try_vec().await?;
    let mut said = Vec::new();
    for row in &rows {
        if let Some(Value::String(text)) = row.get("v") {
            said.push(text.clone());
        }
    }
    Ok(said)
}

/// What no rule here says is left as it is, and `dialog.rule/error` names the
/// rule and says why, before the upgrade and after it. The rule beside it is
/// carried.
async fn left<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let pick = Unmapped::Pick {
        the: "k.d/[symbol]".into(),
        pick: "max".into(),
    };
    let chain = Unmapped::Chain {
        relations: vec!["x/a".into(), "x/b".into()],
    };
    let layer = Unmapped::Layer {
        variable: "l".into(),
    };
    for (body, unmapped, why) in [
        (
            READS_MAX,
            Some(pick),
            "`k.d/[symbol]` is read under `max`, and a collection has no pick: read every entry, and write `(max ?v)` in the head",
        ),
        (
            READS_CHAIN,
            Some(chain),
            "`x/a`, `x/b` are read as one, the first that has a value: write a rule for each",
        ),
        (
            CONCLUDES_IN,
            Some(layer),
            "the head names its layer by `?l`, and which premise binds that was not stored: write the rule again as it was",
        ),
        (
            MAYBE,
            None,
            "is optional but the conclusion requires a value",
        ),
    ] {
        let repo = test_repo(session, peer).await;
        let branch = repo.branch("main").open().perform(session).await?;
        let held = [("x/v", "id:alice", "one"), ("x/k", "id:alice", "c")];
        commit(&branch, session, &held).await?;
        arrive(&branch, session, stored(&[body, CONCLUDES])?).await?;
        branch.refresh(session).await?;
        let before = said(&branch, session).await?;
        let [error] = before.as_slice() else {
            anyhow::bail!("{why}: one reason: {before:?}");
        };
        ensure!(error.contains(why), "{why}: {error}");
        let again = "uninstall the rule and write it again";
        ensure!(error.contains(again), "{why}: {error}");

        // The body stays as it was stored, so a later release can still carry
        // it, and its author can read what it was.
        let whole = kept(&branch, session).await?;
        let source = (source_attr().to_string(), Value::Bytes(bytes(body)?));
        ensure!(whole.contains(&source), "{why}: {whole:?}");

        let upgraded = upgrade(&branch, session).await?;
        assert_eq!(kept(&branch, session).await?, whole, "{why}");
        match unmapped {
            Some(unmapped) => {
                assert_eq!(upgraded.unmapped, [(BEFORE[0].parse()?, vec![unmapped])]);
                ensure!(upgraded.undecodable.is_empty(), "{upgraded:?}");
            }
            None => {
                assert_eq!(upgraded.undecodable, [BEFORE[0].parse::<Entity>()?]);
                ensure!(upgraded.unmapped.is_empty(), "{upgraded:?}");
            }
        }
        let (moved, _) = upgraded.reinstalled.first().context("one is carried")?;
        assert_eq!(moved.to_string(), BEFORE[1]);
        assert_eq!(said(&branch, session).await?, before);
        let [entries, values] = answers(&branch, session).await?;
        assert_eq!(
            (entries.len(), values.len()),
            (1, 0),
            "{entries:?} {values:?}"
        );
    }
    Ok(())
}

#[dialog_common::test]
async fn it_carries_the_rules_of_a_keyed_collection_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    carried(&session, &peer).await?;
    every_layer(&session, &peer).await?;
    left(&session, &peer).await
}

/// Native only: the web has no filesystem.
/// `it_carries_the_rules_of_a_keyed_collection_on_a_volatile_branch` pins the
/// same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_carries_the_rules_of_a_keyed_collection_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    carried(&session, &peer).await?;
    every_layer(&session, &peer).await?;
    left(&session, &peer).await
}
