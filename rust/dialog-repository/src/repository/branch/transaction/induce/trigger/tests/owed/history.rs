//! Where the history an effect asks for does not read. It is asked for apart
//! from the facts only where none of them says that it is needed: here a layer
//! two peers moved apart, one bringing the fact the effect runs for, and the
//! other, later, its edit.

use dialog_capability::{Did, Subject};
use dialog_corpus::Key;
use dialog_corpus::merge::history_scope;
use dialog_corpus::tree::CorpusNode;
use dialog_search_tree::{NodeBody, nodes};

use super::behind::claims::point_beside;
use super::*;

/// The leaves of the tree of `revision` that hold records of its history and no
/// fact.
async fn records<S: PeerSpace>(
    operator: &Peer<S, Session>,
    subject: &Did,
    revision: &Revision,
) -> Result<Vec<Blake3Hash>> {
    let [scope, _] = history_scope();
    let tree = [Blake3Hash::from(*revision.tree.hash())];
    let mut records = Vec::new();
    for block in reachable_blocks(operator, subject, tree).await? {
        let subject = Subject::from(subject.clone());
        let read = nodes::Read::<CorpusNode>::new(subject, block.clone());
        let node = read.perform(operator).await?.expect("the block is held");
        if let NodeBody::Segment(leaf) = node.body() {
            let first = Key::from(leaf.first_key::<Key>()?);
            if scope.contains(&first) {
                records.push(block);
            }
        }
    }
    Ok(records)
}

/// The device ends as one that was never without that history: what a peer
/// changed after the fact stays, and what nobody changed is written, once.
///
/// - Away or held by no store, the commits land without the effect, and the
///   first at which the history reads runs it.
/// - Damaged where this replica holds it, the commit fails and writes nothing,
///   as for any block of the layer, until it is repaired.
async fn waits<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let var = |name: &str| json!({ "?": { "name": name } });
    let listens: InductiveRule = serde_json::from_value(json!({
        "assert!": { "with": { "seen": text("log/seen", Some(NOTES)) } },
        "when": [{
            "assert": { "with": { "done": text("cmd/done", Some(NOTES)) } },
            "where": { "this": var("this"), "done": var("seen") }
        }]
    }))?;
    let listens = listens.labeled(Label {
        trigger: Some("cmd/done".into()),
    })?;
    let a = || Value::String("a".into());
    let many = |rows: &mut Changes, of: &str| -> Result<()> {
        for at in 0..3000 {
            let of = format!("doc:{of}{at}").parse()?;
            rows.associate("doc/body".parse()?, of, a(), Cardinality::Many);
        }
        Ok(())
    };
    // What the layer held before the two moved it.
    let mut rows = Changes::new();
    many(&mut rows, "x")?;
    let base = mint_apart(&repo, &operator, "base", rows).await?;
    let forked = async |name: &str| -> Result<()> {
        let donor = repo.branch(name).open().perform(&operator).await?;
        let from = repo.branch("base").open().perform(&operator).await?;
        donor.set_upstream(from).perform(&operator).await?;
        donor
            .pull(Download::MinimalRanges)
            .perform(&operator)
            .await?;
        Ok(())
    };
    forked("one").await?;
    let one = mint_apart(&repo, &operator, "one", done(&["doc:1"])?).await?;

    for edited in [false, true] {
        let donor = format!("other-{edited}");
        let cell = if edited { "log/seen" } else { "doc/other" };
        forked(&donor).await?;
        let mut rows = Changes::new();
        rows.associate(cell.parse()?, "doc:1".parse()?, a(), Cardinality::Many);
        mint_apart(&repo, &operator, &donor, rows).await?;
        // Among so much that the history has left the root.
        let mut rows = Changes::new();
        rows.dissociate(cell.parse()?, "doc:1".parse()?, a());
        if edited {
            let z = Value::String("z".into());
            rows.associate(cell.parse()?, "doc:1".parse()?, z, Cardinality::Many);
        }
        many(&mut rows, "y")?;
        let other = mint_apart(&repo, &operator, &donor, rows).await?;
        let expected = [row("doc:1", if edited { "z" } else { "a" })];
        let opened = async |name: &str| -> Result<Branch> {
            let branch = repo.branch(name).open().perform(&operator).await?;
            declare(&branch, &operator).await?;
            stacked!(branch, &operator, listens.clone());
            point(&branch, &operator, &base).await?;
            stacked!(branch, &operator, note("doc:6")?);
            point(&branch, &operator, &one).await?;
            point_beside(&branch, &operator, NOTES, &other).await?;
            Ok(branch)
        };

        // A device that is never without it.
        let branch = opened(&format!("plain-{edited}")).await?;
        let failing = Failing::new(operator.clone());
        let through = repo.branch(format!("plain-{edited}")).open();
        let through = through.perform(&failing).await?;
        stacked!(through, &failing, note("doc:9")?);
        let asked = failing.asked();
        branch.refresh(&operator).await?;
        let stack = branch.stack().perform(&operator).await?;
        let wrote = seen(&stack, &operator, Some(NOTES)).await?;
        assert_eq!(wrote, expected, "edited: {edited}");
        let mut alone = records(&operator, branch.of(), &other).await?;
        // Those of the tree the rules ran over did not arrive.
        let ran = [Blake3Hash::from(*base.tree.hash())];
        let ran = reachable_blocks(&operator, branch.of(), ran).await?;
        alone.retain(|block| asked.contains(block) && !ran.contains(block));
        assert!(!alone.is_empty(), "the history has left the root");

        for (fault, lands) in [
            (Fault::Away, true),
            (Fault::Absent, true),
            (Fault::Tampered, true),
            (Fault::Corrupt, false),
            (Fault::Fails, false),
        ] {
            let name = format!("{fault:?}-{edited}").to_lowercase();
            let branch = opened(&name).await?;
            let head = branch.revision();
            let failing = Failing::new(operator.clone());
            for block in &alone {
                failing.fault(block.clone(), fault);
            }
            let through = repo.branch(name.as_str()).open().perform(&failing).await?;
            for of in ["doc:7", "doc:8"] {
                let stack = through.stack().perform(&failing).await?;
                let landed = stack.assert(note(of)?).perform(&failing).await;
                assert_eq!(landed.is_ok(), lands, "{name}: {landed:?}");
                through.refresh(&failing).await?;
                assert_eq!(through.revision() != head, lands, "{name}: written");
            }
            assert!(failing.failed() > 0, "{name}: a commit asked for it");
            let stack = through.stack().perform(&operator).await?;
            let wrote = seen(&stack, &operator, Some(NOTES)).await?;
            let held = if edited { &expected[..] } else { &[] };
            assert_eq!(wrote, held, "{name}: it did not run");

            failing.heal();
            stacked!(through, &failing, note("doc:9")?);
            let stack = through.stack().perform(&operator).await?;
            let wrote = seen(&stack, &operator, Some(NOTES)).await?;
            assert_eq!(wrote, expected, "{name}: read again");

            // Taken away, it does not come back: the effect ran once.
            if !edited {
                let mut taken = Changes::new();
                taken.dissociate("log/seen".parse()?, "doc:1".parse()?, a());
                stacked!(through, &operator, taken.into_layer(NOTES.parse()?));
                stacked!(through, &operator, note("doc:10")?);
                let stack = through.stack().perform(&operator).await?;
                let wrote = seen(&stack, &operator, Some(NOTES)).await?;
                assert_eq!(wrote, NONE, "{name}: once");
            }
        }
    }
    Ok(())
}

/// A rule an upgrade moved runs over what came since the earlier release, and
/// asks for the history of it where a fact from before is concluded again.
/// Where blocks of the tree that release stopped at are gone, which no peer
/// brings back, the commits land all the same: what came since is not to be
/// told, and fires none of it.
async fn moved<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let var = |name: &str| json!({ "?": { "name": name } });
    let premise = |the: &str, value: Json| {
        json!({
            "assert": { "with": { "value": text(the, None) } },
            "where": { "this": var("this"), "value": value }
        })
    };
    let shown: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": { "v": text("cmd/shown", None) } },
        "when": [premise("cmd/done", var("v"))],
        "unless": [premise("cmd/hidden", json!({ "?": {} }))]
    }))?;
    let listens: InductiveRule = serde_json::from_value(json!({
        "assert!": { "with": { "seen": text("log/seen", None) } },
        "when": [premise("cmd/shown", var("seen"))]
    }))?;
    let listens = listens.labeled(Label {
        trigger: Some("cmd/shown".into()),
    })?;
    let a = || Value::String("a".into());
    let many = |rows: &mut Changes, of: &str| -> Result<()> {
        for at in 0..3000 {
            let of = format!("doc:{of}{at}").parse()?;
            rows.associate("doc/body".parse()?, of, a(), Cardinality::Many);
        }
        Ok(())
    };
    // Where the shape of a tree, which goes by random keys, leaves its history
    // as it was, no block of it can be gone: another repository is made.
    let (mut gone, mut tries) = (false, 0);
    loop {
        tries += 1;
        assert!(tries < 20, "a commit replaces a leaf of the history");
        let repo = test_repo(&operator, &peer).await;
        let failing = Failing::new(operator.clone());
        let branch = repo.branch("main").open().perform(&failing).await?;
        let mut held = done(&["doc:1"])?;
        held.associate(
            "cmd/hidden".parse()?,
            "doc:1".parse()?,
            a(),
            Cardinality::Many,
        );
        many(&mut held, "x")?;
        shown.clone().compile()?.assert(&mut held);
        held.associate(
            source_attr(),
            "rule:11111111111111111111111111111111".parse()?,
            Value::Bytes(listens.encode()),
            Cardinality::One,
        );
        arrive(&branch, &operator, held).await?;
        branch.refresh(&operator).await?;
        alone!(branch, &failing, note("doc:5")?);
        let stopped = branch.revision().expect("the branch has a head");

        let mut rows = Changes::new();
        rows.dissociate("cmd/hidden".parse()?, "doc:1".parse()?, a());
        many(&mut rows, "y")?;
        arrive(&branch, &operator, rows).await?;
        branch.refresh(&operator).await?;
        let head = branch.revision().expect("the branch has a head");
        if gone {
            let mut lost = 0;
            let stands = [Blake3Hash::from(*head.tree.hash())];
            let stands = reachable_blocks(&operator, branch.of(), stands).await?;
            for block in records(&operator, branch.of(), &stopped).await? {
                if !stands.contains(&block) {
                    failing.fault(block, Fault::Absent);
                    lost += 1;
                }
            }
            if lost == 0 {
                continue;
            }
        }
        let upgraded = branch.upgrade_rules().perform(&failing).await?;
        assert_eq!(upgraded.reinstalled.len(), 1, "{upgraded:?}");
        for of in ["doc:7", "doc:8"] {
            alone!(branch, &failing, note(of)?);
        }
        assert_eq!(failing.failed() > 0, gone, "gone: {gone}");
        let stack = branch.stack().perform(&operator).await?;
        let wrote = seen(&stack, &operator, None).await?;
        let expected = [row("doc:1", "a")];
        assert_eq!(
            wrote,
            if gone { &[] } else { &expected[..] },
            "gone: {gone}"
        );
        if gone {
            return Ok(());
        }
        gone = true;
    }
}

on_both_providers! {
    moved:
        it_commits_past_a_history_that_is_gone_on_a_volatile_replica,
        it_commits_past_a_history_that_is_gone_on_a_filesystem_replica;
    waits:
        it_waits_for_a_history_an_effect_asks_for_on_a_volatile_replica,
        it_waits_for_a_history_an_effect_asks_for_on_a_filesystem_replica;
}
