//! A single-valued write into a layer is settled as one into the primary
//! is: against that layer's own claims, and, where it repeats the newest of
//! them, against what rules conclude there.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use super::*;
use dialog_query::rule::DeductiveRuleDescriptor;

/// The layers a write is made into beside the primary.
const LAYERS: [&str; 3] = ["session:", "session:own", "memory:notes"];

impl Cell {
    /// The relation's attribute in `layer`, single-valued.
    fn within(self, layer: &str) -> Json {
        json!({ "the": self.concludes(), "as": "Text", "cardinality": "one", "in": layer })
    }

    /// A rule that concludes the relation in `layer` from the label that the
    /// layer `from` holds.
    fn deriving_in(self, layer: &str, from: &str) -> Result<DeductiveRule> {
        let holds =
            |the: &str| json!({ "the": the, "as": "Text", "cardinality": "one", "in": from });
        let mut with = json!({ "label": holds("doc/label") });
        let mut bound = json!({ "this": var("this"), "label": var("tag") });
        if matches!(self, Cell::Entry | Cell::Position) {
            with["key"] = holds("doc/key");
            bound["key"] = var("tag/key");
        }
        let rule: DeductiveRuleDescriptor = serde_json::from_value(json!({
            "deduce": { "with": { "tag": self.within(layer) } },
            "when": [{ "assert": { "with": with }, "where": bound }]
        }))?;
        Ok(rule.compile()?)
    }

    /// The read of the relation for `doc:1` in `layer`.
    fn read_in(self, layer: &str) -> Result<ConceptQuery> {
        let mut query = self.read()?;
        query.predicate = serde_json::from_value(json!({ "with": { "tag": self.within(layer) } }))?;
        Ok(query)
    }
}

/// `the` of `doc:1` as `is` in `layer`, cardinality one.
fn one_in(the: &str, is: &str, layer: &str) -> Result<Changes> {
    let mut changes = Changes::new();
    changes.associate_in(
        entity(layer),
        the.parse()?,
        entity("doc:1"),
        Value::String(is.into()),
        Cardinality::One,
    );
    Ok(changes)
}

/// What a read of `layer` answers.
async fn read_in<S: PeerSpace>(
    env: &Peer<S, Session>,
    stack: &Stack,
    cell: Cell,
    layer: &str,
) -> Result<Vec<Value>> {
    let query = stack.query();
    let rows = query.select(cell.read_in(layer)?).perform(env);
    Ok(tags(rows.try_vec().await?))
}

/// A stack holding `memory:notes`, the rule that concludes `cell` in
/// `layer`, kept in the primary or in the layer itself, and the rule that
/// writes it there on a command.
async fn concluding_in<S: PeerSpace>(
    peers: &(Peer<S, Session>, Peer<S>),
    cell: Cell,
    layer: &str,
    kept: &str,
) -> Result<Stack> {
    let env = &peers.0;
    let stack = holding(peers, layer, &[]).await?;
    let mut rules = Changes::new();
    match kept {
        "primary" => cell.deriving_in(layer, layer)?.assert(&mut rules),
        _ => cell
            .deriving_in(layer, layer)?
            .at(entity(layer))
            .assert(&mut rules),
    }
    cell.writing("assert!", layer)?.assert(&mut rules);
    stack.assert(rules).perform(env).await?;
    let key = one_in("doc/key", cell.key().unwrap_or("a"), layer)?;
    stack.assert(key).perform(env).await?;
    Ok(stack)
}

/// A value saved into a layer again, after a rule concluded a newer one
/// there, is what a read of the layer answers, staged and landed, saved by a
/// commit or by a rule. Saved once more it changes nothing.
async fn stores_a_value_saved_again_into_a_layer<S: PeerSpace>(
    peers: (Peer<S, Session>, Peer<S>),
) -> Result<()> {
    let env = &peers.0;
    let mut wrong = Vec::new();
    for layer in LAYERS {
        for kept in ["primary", "layer"] {
            for cell in Cell::ALL {
                for by_rule in [false, true] {
                    let context =
                        format!("{layer}, rule in the {kept}, {cell:?}, by a rule {by_rule}");
                    let stack = concluding_in(&peers, cell, layer, kept).await?;
                    let line = Line::Stack(stack.clone());
                    let the = cell.relation()?.to_string();
                    let write = async |is: &str| match by_rule {
                        true => line.dispatch(env, cell.command(is)).await,
                        false => line.commit(env, one_in(&the, is, layer)?).await,
                    };
                    write("mine").await?;
                    assert_eq!(
                        read_in(env, &stack, cell, layer).await?,
                        text("mine"),
                        "{context}"
                    );
                    line.commit(env, one_in("doc/label", "concluded", layer)?)
                        .await?;
                    let concluded = read_in(env, &stack, cell, layer).await?;
                    assert_eq!(concluded, text("concluded"), "{context}");
                    if !by_rule {
                        let staged = stack.transaction().assert(one_in(&the, "mine", layer)?);
                        let query = staged.query();
                        let rows = query.select(cell.read_in(layer)?).perform(env);
                        let staged = tags(rows.try_vec().await?);
                        if staged != text("mine") {
                            wrong.push(format!("staged, {context}: {staged:?}"));
                        }
                    }
                    write("mine").await?;
                    let landed = read_in(env, &stack, cell, layer).await?;
                    if landed != text("mine") {
                        wrong.push(format!("{context}: {landed:?}"));
                        continue;
                    }
                    let before = stack.primary().revision();
                    write("mine").await?;
                    if stack.primary().revision() != before {
                        wrong.push(format!("{context}: a save that changes nothing landed"));
                    }
                    write("new").await?;
                    let landed = read_in(env, &stack, cell, layer).await?;
                    if landed != text("new") {
                        wrong.push(format!("{context}, a new value: {landed:?}"));
                    }
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}:\n{}", wrong.len(), wrong.join("\n"));
    Ok(())
}

#[dialog_common::test]
async fn it_stores_a_value_saved_again_into_a_layer() -> Result<()> {
    stores_a_value_saved_again_into_a_layer(test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_stores_a_value_saved_again_into_a_layer_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    stores_a_value_saved_again_into_a_layer(filesystem_session_with_peer(root.path()).await?).await
}

/// Saving what the primary holds already, its newest value, stores nothing,
/// whatever another layer holds, and whether or not a rule could conclude
/// the relation. A read of the primary answers it.
async fn stores_nothing_for_what_another_layer_covers<S: PeerSpace>(
    peers: (Peer<S, Session>, Peer<S>),
) -> Result<()> {
    let env = &peers.0;
    let mut wrong = Vec::new();
    for layer in LAYERS {
        for ruled in [false, true] {
            for cell in Cell::ALL {
                for by_rule in [false, true] {
                    let context = format!("{layer}, a rule {ruled}, {cell:?}, by a rule {by_rule}");
                    let stack = holding(&peers, layer, &[]).await?;
                    let line = Line::Stack(stack.clone());
                    let mut rules = one("doc/key", cell.key().unwrap_or("a"))?;
                    if ruled {
                        cell.deriving()?.assert(&mut rules);
                    }
                    cell.writing("assert!", "memory:")?.assert(&mut rules);
                    line.commit(env, rules).await?;
                    let the = cell.relation()?.to_string();
                    line.commit(env, one(&the, "mine")?).await?;
                    for is in ["7", "8", "9"] {
                        line.commit(env, one_in(&the, is, layer)?).await?;
                    }
                    let before = stack.primary().revision();
                    match by_rule {
                        true => line.dispatch(env, cell.command("mine")).await?,
                        false => line.commit(env, one(&the, "mine")?).await?,
                    }
                    if stack.primary().revision() != before {
                        wrong.push(format!("{context}: it landed"));
                    }
                    let read = read_in(env, &stack, cell, "memory:").await?;
                    if read != text("mine") {
                        wrong.push(format!("{context}: the primary reads {read:?}"));
                    }
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}:\n{}", wrong.len(), wrong.join("\n"));
    Ok(())
}

#[dialog_common::test]
async fn it_stores_nothing_for_what_another_layer_covers() -> Result<()> {
    stores_nothing_for_what_another_layer_covers(test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_stores_nothing_for_what_another_layer_covers_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    let peers = filesystem_session_with_peer(root.path()).await?;
    stores_nothing_for_what_another_layer_covers(peers).await
}

/// A new value saved into a declared layer lands, and stays hidden under one
/// that a rule concludes there from what the primary holds: a layer ranks its
/// values by its own count of commits, and the conclusion stands at the
/// primary's, which is ahead. It is read once the rule concludes nothing. A
/// read of the layer that answers the save, as #2497 asks, changes what this
/// expects.
async fn hides_a_new_value_under_a_conclusion_from_the_primary<S: PeerSpace>(
    peers: (Peer<S, Session>, Peer<S>),
) -> Result<()> {
    let env = &peers.0;
    let layer = "memory:notes";
    for cell in Cell::ALL {
        for by_rule in [false, true] {
            let context = format!("{cell:?}, by a rule {by_rule}");
            let stack = holding(&peers, layer, &[]).await?;
            let line = Line::Stack(stack.clone());
            let mut rules = one("doc/key", cell.key().unwrap_or("a"))?;
            cell.deriving_in(layer, "memory:")?.assert(&mut rules);
            cell.writing("assert!", layer)?.assert(&mut rules);
            line.commit(env, rules).await?;
            let the = cell.relation()?.to_string();
            line.commit(env, one_in(&the, "mine", layer)?).await?;
            line.commit(env, one("doc/label", "concluded")?).await?;
            match by_rule {
                true => line.dispatch(env, cell.command("new")).await?,
                false => line.commit(env, one_in(&the, "new", layer)?).await?,
            }
            let read = read_in(env, &stack, cell, layer).await?;
            assert_eq!(read, text("concluded"), "{context}");
            let mut gone = Changes::new();
            let label = Value::String("concluded".into());
            gone.dissociate("doc/label".parse()?, entity("doc:1"), label);
            line.commit(env, gone).await?;
            let read = read_in(env, &stack, cell, layer).await?;
            assert_eq!(read, text("new"), "{context}, nothing concluded");
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_hides_a_new_value_under_a_conclusion_from_the_primary() -> Result<()> {
    hides_a_new_value_under_a_conclusion_from_the_primary(test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_hides_a_new_value_under_a_conclusion_from_the_primary_on_the_filesystem() -> Result<()>
{
    let root = tempfile::tempdir()?;
    let peers = filesystem_session_with_peer(root.path()).await?;
    hides_a_new_value_under_a_conclusion_from_the_primary(peers).await
}

/// A single-valued write of a new value into a session layer waits for no
/// round trip that a write under cardinality many does not, which replaces
/// nothing and so has nothing to settle, on a replica that holds no block:
/// the layer's rows are here, so nothing is read of the declared layer beside
/// it, and the rule index is not asked before a write that repeats a row.
/// Into a layer that stands already that is one round trip at most. The first
/// write into a layer reads what declares it, whatever it writes.
#[dialog_common::test]
async fn it_waits_for_nothing_more_to_settle_a_new_value_in_a_session_layer() -> Result<()> {
    let peers = test_session_with_peer().await;
    let env = &peers.0;
    let layer = "session:own";
    for cell in Cell::ALL {
        for ruled in [false, true] {
            for stands in [false, true] {
                let context = format!("{cell:?}, a rule {ruled}, the layer stands {stands}");
                let mut trips = Vec::new();
                for cardinality in [Cardinality::Many, Cardinality::One] {
                    let repo = test_repo(&peers.0, &peers.1).await;
                    let branch = repo.branch("main").open().perform(env).await?;
                    let line = Line::Stack(branch.clone().stack().perform(env).await?);
                    let mut rules = unrelated_rules(1_000)?;
                    LayerDeclaration::new(entity("memory:notes"), LayerType::Branch)
                        .assert(&mut rules);
                    if ruled {
                        cell.deriving_in(layer, layer)?.assert(&mut rules);
                    }
                    line.commit(env, rules).await?;
                    let the = cell.relation()?.to_string();
                    line.commit(env, one_in(&the, "theirs", "memory:notes")?)
                        .await?;
                    HeldCaches::of(env).release(&repo.did());
                    let branch = repo.branch("main").load().perform(env).await?;
                    let stack = branch.stack().perform(env).await?;
                    if stands {
                        let held = one_in(&the, "held", layer)?;
                        stack.assert(held).perform(env).await?;
                    }
                    HeldCaches::of(env).release(&repo.did());
                    let cold = Counting::new(env.clone()).as_remote();
                    let mut new = Changes::new();
                    new.associate_in(
                        entity(layer),
                        the.parse()?,
                        entity("doc:1"),
                        Value::String("new".into()),
                        cardinality,
                    );
                    let write = stack.transaction().assert(new);
                    let write = write.commit().publish().perform(&cold);
                    let (landed, rounds) = cold.rounds(Order::Together, write).await;
                    landed?;
                    if cardinality == Cardinality::One {
                        let read = read_in(env, &stack, cell, layer).await?;
                        assert_eq!(read, text("new"), "{context}");
                    }
                    trips.push(rounds);
                }
                assert!(trips[1].len() <= trips[0].len(), "{context}: {trips:?}");
                assert!(!stands || trips[1].len() <= 1, "{context}: {trips:?}");
            }
        }
    }
    Ok(())
}
