//! Declarations on a live stack, from a second independent review of
//! the change that builds layers declared live: a declaration naming no
//! type of layer, wherever it lies and however the stack comes to read
//! it, declares nothing and unseats nothing; a retraction on a replica
//! holding two claims of one cell; a resolution racing a publish; what
//! a dispatch that declared a layer records; and the rows of a layer
//! held throughout, across declarations, reads and polls interleaved.

use super::*;
#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;

fn late() -> Entity {
    entity("session:late")
}

/// `<layer> dialog.layer/type weird:`: a declaration naming no type of
/// layer.
fn typo(layer: &Entity) -> Changes {
    let mut typo = Changes::new();
    dialog_query::the!("dialog.layer/type")
        .of(layer.clone())
        .is(entity("weird:"))
        .assert(&mut typo);
    typo
}

/// The rows of `doc/title` in `layer`, read fresh through `stack`.
async fn titles_of<S: dialog_peer::PeerSpace>(
    stack: &Stack,
    operator: &dialog_peer::Peer<S, dialog_peer::Session>,
    layer: &Entity,
) -> Result<Vec<String>>
where
    dialog_peer::Peer<S, dialog_peer::Session>: crate::OpenStackEnv + Clone + 'static,
{
    let rows: Vec<Claim> = stack
        .query()
        .select(titles_in(layer))
        .perform(operator)
        .try_vec()
        .await?;
    Ok(claims(&rows))
}

/// A branch on `operator`'s storage whose tree declares `layers`.
async fn declaring<S: dialog_peer::PeerSpace>(
    operator: &dialog_peer::Peer<S, dialog_peer::Session>,
    peer: &dialog_peer::Peer<S>,
    layers: &[(Entity, LayerType)],
) -> Result<(crate::Repository<dialog_credentials::Credential>, Branch)>
where
    dialog_peer::Peer<S, dialog_peer::Session>: crate::OpenStackEnv + Clone + 'static,
{
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    let mut transaction = branch.transaction();
    for (layer, kind) in layers {
        transaction = transaction.assert(LayerDeclaration::new(layer.clone(), *kind));
    }
    transaction.commit().publish().perform(operator).await?;
    branch.refresh(operator).await?;
    Ok((repo, branch))
}

/// The primary's tree declares `session:a`; the stack writes a row into
/// it; a dispatch through the stack declares it again as `weird:`, which
/// commits; then another handle commits something unrelated and the
/// branch refreshes, so the stack reads the tree afresh. The layer stays
/// held with its row through all of it, a further write into it
/// succeeds, as on main, and a stack opened afresh on the tree is
/// refused with `InvalidPlacement`, as on main.
async fn a_typo_redeclaration_then_a_foreign_commit<S: dialog_peer::PeerSpace>(
    operator: &dialog_peer::Peer<S, dialog_peer::Session>,
    peer: &dialog_peer::Peer<S>,
) -> Result<()>
where
    dialog_peer::Peer<S, dialog_peer::Session>: crate::OpenStackEnv + Clone + 'static,
{
    let (repo, branch) = declaring(operator, peer, &[(a(), LayerType::Session)]).await?;
    let stack = branch.stack().perform(operator).await?;
    let doc = entity("doc:1");
    stack
        .assert(title_at(&doc, "kept", &a()))
        .perform(operator)
        .await?;
    let head = stack.primary().revision();
    stack.assert(typo(&a())).perform(operator).await?;
    assert_ne!(stack.primary().revision(), head, "the typo commits");
    assert!(stack.layers().contains(&a()));
    assert_eq!(
        titles_of(&stack, operator, &a()).await?,
        vec![row(&doc, "kept")]
    );

    let handle = repo.branch("main").open().perform(operator).await?;
    handle
        .transaction()
        .assert(title(&entity("doc:2"), "foreign"))
        .commit()
        .publish()
        .perform(operator)
        .await?;
    branch.refresh(operator).await?;
    assert_eq!(
        titles_of(&stack, operator, &a()).await?,
        vec![row(&doc, "kept")],
        "read afresh, the tree's typo unseats nothing"
    );
    assert!(stack.layers().contains(&a()), "held");
    stack
        .assert(title_at(&entity("doc:3"), "again", &a()))
        .perform(operator)
        .await?;
    assert_eq!(
        titles_of(&stack, operator, &a()).await?,
        vec![row(&doc, "kept"), row(&entity("doc:3"), "again")]
    );

    let reopened = branch.stack().perform(operator).await;
    assert!(
        matches!(&reopened, Err(CommitError::InvalidPlacement { attribute, .. })
            if *attribute == format!("dialog.layer/type of {}", a())),
        "a stack opened afresh refuses the typo, as on main"
    );
    Ok(())
}

#[dialog_common::test]
async fn a_typo_redeclaration_then_a_foreign_commit_keeps_the_layer() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    a_typo_redeclaration_then_a_foreign_commit(&operator, &peer).await
}

/// [`a_typo_redeclaration_then_a_foreign_commit_keeps_the_layer`] on the
/// filesystem provider; wasm has none and runs the volatile one.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn a_typo_redeclaration_then_a_foreign_commit_keeps_the_layer_on_the_filesystem() -> Result<()>
{
    let root = tempfile::tempdir()?;
    let (operator, peer) = filesystem_session_with_peer(root.path()).await?;
    a_typo_redeclaration_then_a_foreign_commit(&operator, &peer).await
}

/// The same typo, followed only by the stack's own dispatches: the
/// layer stays held with its row.
async fn a_typo_redeclaration_then_own_dispatches<S: dialog_peer::PeerSpace>(
    operator: &dialog_peer::Peer<S, dialog_peer::Session>,
    peer: &dialog_peer::Peer<S>,
) -> Result<()>
where
    dialog_peer::Peer<S, dialog_peer::Session>: crate::OpenStackEnv + Clone + 'static,
{
    let (_repo, branch) = declaring(operator, peer, &[(a(), LayerType::Session)]).await?;
    let stack = branch.stack().perform(operator).await?;
    let doc = entity("doc:1");
    stack
        .assert(title_at(&doc, "kept", &a()))
        .perform(operator)
        .await?;
    stack.assert(typo(&a())).perform(operator).await?;
    for round in 0..3 {
        stack
            .assert(title(&entity(&format!("doc:own{round}")), "own"))
            .perform(operator)
            .await?;
    }
    assert!(stack.layers().contains(&a()));
    assert_eq!(
        titles_of(&stack, operator, &a()).await?,
        vec![row(&doc, "kept")]
    );
    stack
        .assert(title_at(&entity("doc:2"), "more", &a()))
        .perform(operator)
        .await?;
    Ok(())
}

#[dialog_common::test]
async fn a_typo_redeclaration_then_own_dispatches_keeps_the_layer() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    a_typo_redeclaration_then_own_dispatches(&operator, &peer).await
}

/// [`a_typo_redeclaration_then_own_dispatches_keeps_the_layer`] on the
/// filesystem provider; wasm has none and runs the volatile one.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn a_typo_redeclaration_then_own_dispatches_keeps_the_layer_on_the_filesystem() -> Result<()>
{
    let root = tempfile::tempdir()?;
    let (operator, peer) = filesystem_session_with_peer(root.path()).await?;
    a_typo_redeclaration_then_own_dispatches(&operator, &peer).await
}

/// A typo in the primary's session store, of a layer the tree declares
/// and of one the store itself declared: each stays held with its row,
/// and a further write into it succeeds. A stack opened afresh is
/// refused with `InvalidPlacement`, as on main.
async fn a_typo_in_the_session_store<S: dialog_peer::PeerSpace>(
    operator: &dialog_peer::Peer<S, dialog_peer::Session>,
    peer: &dialog_peer::Peer<S>,
) -> Result<()>
where
    dialog_peer::Peer<S, dialog_peer::Session>: crate::OpenStackEnv + Clone + 'static,
{
    let (_repo, branch) = declaring(operator, peer, &[(a(), LayerType::Session)]).await?;
    let mut declared = Changes::new();
    LayerDeclaration::new(b(), LayerType::Session).assert(&mut declared);
    branch.overlay().apply(declared)?;
    let stack = branch.stack().perform(operator).await?;
    let doc = entity("doc:1");
    stack
        .assert(title_at(&doc, "in a", &a()))
        .assert(title_at(&doc, "in b", &b()))
        .perform(operator)
        .await?;
    branch.overlay().apply(typo(&a()))?;
    branch.overlay().apply(typo(&b()))?;
    for layer in [a(), b()] {
        assert!(
            !titles_of(&stack, operator, &layer).await?.is_empty(),
            "{layer} keeps its row"
        );
        assert!(stack.layers().contains(&layer), "{layer} held");
    }
    stack
        .assert(title_at(&entity("doc:2"), "more", &a()))
        .assert(title_at(&entity("doc:2"), "more", &b()))
        .perform(operator)
        .await?;
    let reopened = branch.stack().perform(operator).await;
    assert!(
        matches!(&reopened, Err(CommitError::InvalidPlacement { .. })),
        "a stack opened afresh refuses the typo, as on main"
    );
    Ok(())
}

#[dialog_common::test]
async fn a_typo_in_the_session_store_keeps_the_layers() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    a_typo_in_the_session_store(&operator, &peer).await
}

/// [`a_typo_in_the_session_store_keeps_the_layers`] on the filesystem
/// provider; wasm has none and runs the volatile one.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn a_typo_in_the_session_store_keeps_the_layers_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, peer) = filesystem_session_with_peer(root.path()).await?;
    a_typo_in_the_session_store(&operator, &peer).await
}

/// `Stack::declare` given one `Changes` holding a declaration naming no
/// type of layer and a valid one holds the valid one alone, and a typo
/// of a layer the stack declared unseats nothing: the rejected
/// declaration is not among [`Stack::declared`].
#[dialog_common::test]
async fn a_declaration_beside_a_typo_is_held_and_a_typo_unseats_nothing() -> Result<()> {
    let (operator, _repo, branch) = primary(&[], &[]).await?;
    let stack = branch.stack().perform(&operator).await?;
    let z = entity("session:z");
    let mut both = typo(&z);
    LayerDeclaration::new(late(), LayerType::Session).assert(&mut both);
    stack.declare(both);
    assert!(stack.layers().contains(&late()), "the valid one is held");
    assert!(!stack.layers().contains(&z));
    let declared: Vec<Entity> = stack
        .declared()
        .iter()
        .map(|(layer, _, _)| layer.clone())
        .collect();
    assert_eq!(declared, vec![late()], "the typo is not held");
    let doc = entity("doc:1");
    stack
        .assert(title_at(&doc, "x", &late()))
        .perform(&operator)
        .await?;
    let refused = stack
        .assert(title_at(&doc, "x", &z))
        .perform(&operator)
        .await;
    assert!(
        matches!(&refused, Err(CommitError::UnboundLayer { layer, .. }) if *layer == z.to_string())
    );

    stack.declare(typo(&late()));
    assert!(stack.layers().contains(&late()), "a typo unseats nothing");
    assert_eq!(
        fresh_claims(&stack, &operator, titles_in(&late())).await?,
        vec![row(&doc, "x")]
    );
    Ok(())
}

/// `<layer> dialog.layer/type <kind>`, a claim that succeeds none.
fn concurrent_claim(layer: &Entity, kind: &str) -> Changes {
    let mut changes = Changes::new();
    AttributeStatement {
        the: QueryRelation::from(
            "dialog.layer/type"
                .parse::<dialog_corpus::Relation>()
                .expect("an attribute"),
        ),
        of: layer.clone(),
        is: dialog_corpus::Value::Entity(entity(kind)),
        cause: None,
        cardinality: Some(Cardinality::Many),
    }
    .assert(&mut changes);
    changes
}

/// A cell of `dialog.layer/type` holding two claims, as on a replica
/// that merged two: a session claim, then a channel claim the stack
/// elects. A dispatch through the stack retracts the channel claim: the
/// session claim still stands, and the stack converges on what a stack
/// opened afresh on the tree holds.
#[dialog_common::test]
async fn a_retraction_of_one_of_two_claims_agrees_with_a_fresh_read() -> Result<()> {
    let layer = entity("chan:a");
    let (operator, _repo, branch) = primary(&[(layer.clone(), LayerType::Session)], &[]).await?;
    branch
        .transaction()
        .assert(concurrent_claim(&layer, "channel:"))
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    branch.refresh(&operator).await?;
    let stack = branch.stack().perform(&operator).await?;
    let elected = |stack: &Stack| {
        stack
            .layer(&layer)
            .map(|held| (held.ephemeral().is_some(), held.channel().is_some()))
    };
    assert_eq!(elected(&stack), Some((false, true)), "the channel claim");

    stack
        .invocation()
        .retract(LayerDeclaration::new(layer.clone(), LayerType::Channel))
        .perform(&operator)
        .await?;
    let _ = fresh_claims(&stack, &operator, titles(None)).await?;
    let fresh = branch.stack().perform(&operator).await?;
    assert_eq!(elected(&fresh), Some((true, false)), "a fresh read");
    assert_eq!(elected(&stack), elected(&fresh), "the live stack agrees");
    Ok(())
}

/// A resolution reading the primary's moved tree and its session store
/// while a publish moves the tree the stack holds: the tree it read is
/// not kept, the publish's standing, but the session store it read is,
/// so a layer declared there is held at once, not at some later poll.
#[dialog_common::test]
async fn a_resolution_racing_a_publish_keeps_the_session_store_it_read() -> Result<()> {
    let (operator, repo, branch) = primary(&[], &[]).await?;
    let stack = branch.stack().perform(&operator).await?;
    let seen = stack.primary().revision().map(|head| head.tree);
    let handle = repo.branch("main").open().perform(&operator).await?;
    handle
        .transaction()
        .assert(title(&entity("doc:1"), "foreign"))
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    branch.refresh(&operator).await?;
    let mut declared = Changes::new();
    LayerDeclaration::new(late(), LayerType::Session).assert(&mut declared);
    branch.overlay().apply(declared)?;

    let layout = &stack.inner.layout;
    let head = stack.primary().revision();
    let pending = layout.pending(head.as_ref()).expect("both moved");
    assert!(pending.tree && pending.overlay);
    let read = layout
        .read(
            head.as_ref(),
            crate::erased(&operator),
            pending.tree,
            pending.overlay,
            false,
        )
        .await?;
    // A publish lands between the read and its laying.
    let tip = head.as_ref().map(|head| head.tree.clone()).expect("a head");
    layout.published(seen.as_ref(), &tip, &[]);
    let generation = layout.generation();
    layout.lay(pending, read);
    assert!(stack.layers().contains(&late()), "held at once");
    assert!(layout.generation() > generation);
    stack
        .assert(title_at(&entity("doc:2"), "x", &late()))
        .perform(&operator)
        .await?;
    Ok(())
}

/// A dispatch that declares a session layer and a channel records their
/// revisions in the stack's own layer as it publishes, as a stack
/// opened with them declared records them as it opens: nothing is left
/// for the next dispatch to record.
#[dialog_common::test]
async fn a_dispatch_declaring_layers_records_where_they_stand() -> Result<()> {
    let (operator, _repo, branch) = primary(&[], &[]).await?;
    let stack = branch.stack().perform(&operator).await?;
    let channel = entity("chan:late");
    stack
        .assert(LayerDeclaration::new(late(), LayerType::Session))
        .assert(LayerDeclaration::new(channel.clone(), LayerType::Channel))
        .perform(&operator)
        .await?;
    assert!(stack.layers().contains(&late()));
    assert!(stack.layers().contains(&channel));
    assert!(!stack.unrecorded(), "every layer held is recorded");
    for layer in [late(), channel] {
        assert!(
            !stack
                .own()
                .scan(
                    &dialog_corpus::Selector::new()
                        .the(crate::revision_attr())
                        .of(layer.clone())
                )
                .is_empty(),
            "{layer}'s revision row"
        );
    }
    Ok(())
}

/// A layer declared in the tree keeps every row written into it while,
/// round after round, other layers are declared and undeclared by
/// dispatches, other handles and the stack, and reads and polls run
/// concurrently with the dispatches.
#[dialog_common::test]
async fn the_rows_of_a_held_layer_survive_interleaved_declarations() -> Result<()> {
    let (operator, repo, branch) = primary(&[(a(), LayerType::Session)], &[]).await?;
    let stack = branch.stack().perform(&operator).await?;
    let mut subscription = stack.subscribe(titles_in(&a()));
    stack.settle(&operator).await?;
    subscription.poll();
    let handle = repo.branch("main").open().perform(&operator).await?;
    let mut expected: Vec<String> = Vec::new();
    for round in 0..30u32 {
        let doc = entity(&format!("doc:{round}"));
        let other = entity(&format!("session:o{}", round % 3));
        let write = stack.assert(title_at(&doc, "r", &a()));
        let write = if round % 2 == 0 {
            write.assert(LayerDeclaration::new(other, LayerType::Session))
        } else {
            write.retract(LayerDeclaration::new(other, LayerType::Session))
        };
        let read = fresh_claims(&stack, &operator, titles_in(&a()));
        let settle = stack.settle(&operator);
        let (written, read, settled) = futures_util::join!(write.perform(&operator), read, settle);
        written?;
        read?;
        settled?;
        expected.push(row(&doc, "r"));
        if round % 3 == 0 {
            handle.refresh(&operator).await?;
            handle
                .transaction()
                .assert(LayerDeclaration::new(
                    entity(&format!("session:f{round}")),
                    LayerType::Session,
                ))
                .commit()
                .publish()
                .perform(&operator)
                .await?;
            branch.refresh(&operator).await?;
        }
        if round % 5 == 0 {
            stack.declare(LayerDeclaration::new(
                entity(&format!("session:d{round}")),
                LayerType::Session,
            ));
        }
        let mut want = expected.clone();
        want.sort();
        assert!(stack.layers().contains(&a()), "round {round}: a held");
        assert_eq!(
            fresh_claims(&stack, &operator, titles_in(&a())).await?,
            want,
            "round {round}: the rows of a"
        );
    }
    stack.schedule_poll();
    stack.settle(&operator).await?;
    for delta in subscription.poll() {
        assert!(delta.retracted.is_empty(), "nothing of a is retracted");
    }
    assert_eq!(subscription.results().len(), expected.len());
    Ok(())
}

/// Layers declared through another handle, round after round, while a
/// read at an older head races the refresh: the stack converges on
/// every layer declared, and a write into the newest succeeds.
#[dialog_common::test]
async fn reads_at_older_heads_never_hold_the_layers_back() -> Result<()> {
    let (operator, repo, branch) = primary(&[], &[]).await?;
    let stack = branch.stack().perform(&operator).await?;
    let handle = repo.branch("main").open().perform(&operator).await?;
    let mut heads = Vec::new();
    for round in 0..20u32 {
        let layer = entity(&format!("session:h{round}"));
        heads.push(stack.primary().revision());
        handle.refresh(&operator).await?;
        handle
            .transaction()
            .assert(LayerDeclaration::new(layer.clone(), LayerType::Session))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let older = heads[(round as usize) / 2].clone();
        let (resolved, refreshed) = futures_util::join!(
            stack.resolve_at(older.as_ref(), &operator),
            branch.refresh(&operator)
        );
        resolved?;
        refreshed?;
        let _ = fresh_claims(&stack, &operator, titles(None)).await?;
        for back in 0..=round {
            let held = entity(&format!("session:h{back}"));
            assert!(stack.layers().contains(&held), "round {round}: h{back}");
        }
        stack
            .assert(title_at(&entity("doc:1"), &format!("{round}"), &layer))
            .perform(&operator)
            .await?;
    }
    Ok(())
}

/// One dispatch that declares a layer and writes into it is refused
/// with `UnboundLayer`, nothing written and the layer not built: a
/// dispatch routes its writes over the layers held as it began. The
/// next dispatch, once the declaration is published, writes into it.
#[dialog_common::test]
async fn a_layer_declared_and_written_in_one_dispatch_is_refused() -> Result<()> {
    let (operator, _repo, branch) = primary(&[], &[]).await?;
    let stack = branch.stack().perform(&operator).await?;
    let head = stack.primary().revision();
    let doc = entity("doc:1");
    let result = stack
        .assert(LayerDeclaration::new(late(), LayerType::Session))
        .assert(title_at(&doc, "same", &late()))
        .perform(&operator)
        .await;
    assert!(
        matches!(&result, Err(CommitError::UnboundLayer { layer, .. }) if *layer == late().to_string())
    );
    assert_eq!(stack.primary().revision(), head, "nothing committed");
    assert!(!stack.layers().contains(&late()));
    Ok(())
}

/// A layer declared through another handle is not held by a stack whose
/// handle has not refreshed: a write into it is refused with
/// `UnboundLayer`, nothing written, until the branch refreshes.
#[dialog_common::test]
async fn a_layer_declared_through_an_unrefreshed_handle_is_not_held() -> Result<()> {
    let (operator, repo, branch) = primary(&[], &[]).await?;
    let stack = branch.stack().perform(&operator).await?;
    let handle = repo.branch("main").open().perform(&operator).await?;
    handle
        .transaction()
        .assert(LayerDeclaration::new(late(), LayerType::Session))
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    let doc = entity("doc:1");
    let refused = stack
        .assert(title_at(&doc, "x", &late()))
        .perform(&operator)
        .await;
    assert!(
        matches!(&refused, Err(CommitError::UnboundLayer { layer, .. }) if *layer == late().to_string())
    );
    assert!(
        fresh_claims(&stack, &operator, titles(None))
            .await?
            .is_empty()
    );
    branch.refresh(&operator).await?;
    stack
        .assert(title_at(&doc, "x", &late()))
        .perform(&operator)
        .await?;
    assert_eq!(
        fresh_claims(&stack, &operator, titles_in(&late())).await?,
        vec![row(&doc, "x")]
    );
    Ok(())
}
