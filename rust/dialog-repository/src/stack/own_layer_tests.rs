//! A write under cardinality one into the primary replaces the value the
//! primary held, whatever another layer holds of the cell: a layer counts
//! its own commits, so which of two layers' values is the newer says
//! nothing of which was written last.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Cardinality, Changes, Entity, Selector, Statement as _, Update as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::rule::DeduceDescriptor;
use futures_util::TryStreamExt as _;
use serde_json::{Value as Json, json};

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::test_repo;
use crate::{Branch, Download, LayerDeclaration, LayerType};

fn entity(name: &str) -> Entity {
    name.parse().expect("an entity")
}

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

/// `the` of `of` as `n`, under one, in `layer` or the primary.
fn put(the: &str, of: &str, n: u128, layer: Option<&str>) -> Result<Changes> {
    let (the, of, is) = (the.parse()?, entity(of), Value::UnsignedInt(n));
    let mut changes = Changes::new();
    match layer {
        Some(layer) => changes.associate_in(entity(layer), the, of, is, Cardinality::One),
        None => changes.associate(the, of, is, Cardinality::One),
    }
    Ok(changes)
}

/// A rule that could conclude `n/q`, and concludes nothing here.
fn idle() -> Result<Changes> {
    let read = |the: &str| {
        json!({
            "assert": { "the": { "symbol:": the }, "cardinality": "many" },
            "where": { "of": var("this"), "is": var("n") }
        })
    };
    let rule: DeduceDescriptor = serde_json::from_value(json!({
        "deduce": [{
            "attribute": { "the": "n/q", "cardinality": "one" },
            "of": var("this"),
            "is": var("n")
        }],
        "when": [read("n/s"), read("n/f")]
    }))?;
    let mut changes = Changes::new();
    rule.compile()?.assert(&mut changes);
    Ok(changes)
}

/// The values `branch` stores for `n/q` of `doc:1`, sorted.
async fn stored<S: PeerSpace>(branch: &Branch, env: &Peer<S, Session>) -> Result<Vec<Value>> {
    let selector = Selector::new().the("n/q".parse()?).of(entity("doc:1"));
    let rows = branch.claims().select(selector).perform(env).await?;
    let rows: Vec<_> = rows.try_collect().await?;
    let mut values = Vec::new();
    for row in rows {
        values.push(row.to_owned()?.is);
    }
    values.sort_by_key(|value| format!("{value:?}"));
    Ok(values)
}

/// The primary holds 2, another layer takes 0 after `earlier` commits of
/// its own, and 1 is written into the primary: it holds 1 alone, here and
/// on a replica that pulls it, and nothing once the 1 is retracted.
async fn replaces_the_primarys_own_value<S: PeerSpace>(
    peers: (Peer<S, Session>, Peer<S>),
) -> Result<()> {
    let env = &peers.0;
    for ruled in [false, true] {
        for layer in ["session:a", "memory:a"] {
            for earlier in 0..=6 {
                let context = format!("ruled {ruled}, {layer}, after {earlier}");
                let repo = test_repo(&peers.0, &peers.1).await;
                let branch = repo.branch("main").open().perform(env).await?;
                let stack = branch.stack().perform(env).await?;
                let mut setup = Changes::new();
                LayerDeclaration::new(entity("memory:a"), LayerType::Branch).assert(&mut setup);
                if ruled {
                    setup.merge(idle()?);
                }
                stack.assert(setup).perform(env).await?;
                stack
                    .assert(put("n/q", "doc:1", 2, None)?)
                    .perform(env)
                    .await?;
                for n in 0..earlier {
                    let beside = put("n/p", &format!("doc:p{n}"), 0, Some(layer))?;
                    stack.assert(beside).perform(env).await?;
                }
                stack
                    .assert(put("n/q", "doc:1", 0, Some(layer))?)
                    .perform(env)
                    .await?;
                stack
                    .assert(put("n/q", "doc:1", 1, None)?)
                    .perform(env)
                    .await?;
                let one = vec![Value::UnsignedInt(1)];
                assert_eq!(stored(stack.primary(), env).await?, one, "{context}");

                branch.refresh(env).await?;
                let theirs = repo.branch("theirs").open().perform(env).await?;
                theirs.set_upstream(&branch).perform(env).await?;
                theirs.pull(Download::MinimalRanges).perform(env).await?;
                assert_eq!(stored(&theirs, env).await?, one, "pulled: {context}");

                let mut retracted = Changes::new();
                retracted.dissociate("n/q".parse()?, entity("doc:1"), Value::UnsignedInt(1));
                stack.assert(retracted).perform(env).await?;
                assert_eq!(stored(stack.primary(), env).await?, [], "{context}");
            }
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_replaces_the_primarys_own_value() -> Result<()> {
    replaces_the_primarys_own_value(test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_replaces_the_primarys_own_value_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    replaces_the_primarys_own_value(filesystem_session_with_peer(root.path()).await?).await
}
