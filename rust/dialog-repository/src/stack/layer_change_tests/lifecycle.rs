//! A layer's life on a live stack, from an independent review of the
//! change that builds layers declared live: a layer dropped and declared
//! again, a declaration naming no type of layer, a read at a head the
//! primary has left, and rules over a layer that is missing or comes to
//! exist.

use super::*;
#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;

fn late() -> Entity {
    entity("session:late")
}

/// `doc/copy(e) in <to> := t, doc/mark(e) := t :- doc/title(e) = t`: an
/// inductive rule whose head has one cell in `to` and one in the
/// primary.
fn copy_and_mark(to: &Entity) -> Result<dialog_query::InductiveRule> {
    Ok(serde_json::from_value(serde_json::json!({
        "assert!": {
            "with": {
                "copy": { "the": "doc/copy", "as": "Text", "in": to.to_string() },
                "mark": { "the": "doc/mark", "as": "Text" }
            }
        },
        "when": [
            {
                "assert": { "with": { "title": { "the": "doc/title", "as": "Text" } } },
                "where": {
                    "this": { "?": { "name": "this" } },
                    "title": { "?": { "name": "copy" } }
                }
            },
            {
                "assert": { "with": { "title": { "the": "doc/title", "as": "Text" } } },
                "where": {
                    "this": { "?": { "name": "this" } },
                    "title": { "?": { "name": "mark" } }
                }
            }
        ]
    }))?)
}

/// A branch holding `rule`, with no layer declared, and the operator.
async fn ruled(
    rule: dialog_query::InductiveRule,
) -> Result<(
    Operator,
    crate::Repository<dialog_credentials::Credential>,
    Branch,
)> {
    let (operator, repo, branch) = primary(&[], &[]).await?;
    branch
        .transaction()
        .assert(rule)
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    branch.refresh(&operator).await?;
    Ok((operator, repo, branch))
}

/// One dispatch writes a row into `session:a` and retracts its
/// declaration. The layer is dropped with the row; declared again, it
/// is a new layer and holds nothing: no read and no subscription sees
/// the dropped one's row.
#[dialog_common::test]
async fn a_layer_undeclared_by_the_dispatch_writing_into_it_comes_back_empty() -> Result<()> {
    let (operator, _repo, branch) = primary(&[(a(), LayerType::Session)], &[]).await?;
    let stack = branch.stack().perform(&operator).await?;
    let doc = entity("doc:1");
    let mut in_a = stack.subscribe(titles_in(&a()));
    stack.settle(&operator).await?;
    in_a.poll();
    stack
        .assert(title_at(&doc, "ghost", &a()))
        .retract(LayerDeclaration::new(a(), LayerType::Session))
        .perform(&operator)
        .await?;
    assert!(!stack.layers().contains(&a()), "dropped");
    stack.settle(&operator).await?;
    assert!(
        in_a.poll().iter().all(|delta| delta.asserted.is_empty()),
        "the row of a dropped layer is never delivered"
    );

    stack.declare(LayerDeclaration::new(a(), LayerType::Session));
    stack.settle(&operator).await?;
    assert!(stack.layers().contains(&a()), "declared again");
    assert!(
        in_a.poll().iter().all(|delta| delta.asserted.is_empty()),
        "nothing delivered of the dropped layer"
    );
    assert!(
        fresh_claims(&stack, &operator, titles_in(&a()))
            .await?
            .is_empty(),
        "a layer declared again holds no row of the one dropped"
    );
    assert!(
        stack
            .layer(&a())
            .and_then(|layer| layer.ephemeral().map(|memory| memory.is_empty()))
            .unwrap_or(false),
        "its store is empty"
    );
    Ok(())
}

/// A layer dropped by the stack's own declaration and declared again
/// holds nothing of what was written into it before it was dropped.
#[dialog_common::test]
async fn a_session_layer_declared_again_holds_nothing_of_the_dropped_one() -> Result<()> {
    let (operator, _repo, branch) = primary(&[], &[]).await?;
    let stack = branch.stack().perform(&operator).await?;
    let doc = entity("doc:1");
    stack.declare(LayerDeclaration::new(late(), LayerType::Session));
    stack
        .assert(title_at(&doc, "before", &late()))
        .perform(&operator)
        .await?;
    let mut undeclared = Changes::new();
    LayerDeclaration::new(late(), LayerType::Session).retract(&mut undeclared);
    stack.declare(undeclared);
    assert!(!stack.layers().contains(&late()));
    stack.declare(LayerDeclaration::new(late(), LayerType::Session));
    assert!(
        fresh_claims(&stack, &operator, titles_in(&late()))
            .await?
            .is_empty()
    );
    Ok(())
}

/// A dispatch whose writes into the primary hold a `dialog.layer/type`
/// naming no type of layer commits as it does on main: every row it
/// wrote lands, the one in a session layer among them, and the bad
/// declaration declares nothing on the live stack. A stack opened on the
/// primary afterwards refuses it, as opening one did before.
#[dialog_common::test]
async fn a_dispatch_declaring_no_type_of_layer_commits_whole() -> Result<()> {
    let (operator, _repo, branch) = primary(&[(a(), LayerType::Session)], &[]).await?;
    let stack = branch.stack().perform(&operator).await?;
    let head = stack.primary().revision();
    let doc = entity("doc:1");
    let mut bogus = Changes::new();
    dialog_query::the!("dialog.layer/type")
        .of(entity("session:z"))
        .is(entity("weird:"))
        .assert(&mut bogus);
    stack
        .assert(bogus)
        .assert(title_at(&doc, "row", &a()))
        .assert(title(&doc, "primary"))
        .perform(&operator)
        .await?;
    assert_ne!(stack.primary().revision(), head, "published");
    assert!(!stack.layers().contains(&entity("session:z")));
    assert_eq!(
        fresh_claims(&stack, &operator, titles(None)).await?,
        vec![row(&doc, "primary"), row(&doc, "row")],
        "both rows landed"
    );
    // A later read that reads the primary's declarations again reads the
    // bad one as declaring nothing.
    let handle = branch.clone();
    handle
        .transaction()
        .assert(title(&entity("doc:2"), "moved"))
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    assert_eq!(
        fresh_claims(&stack, &operator, titles_in(&a())).await?,
        vec![row(&doc, "row")],
        "the live stack reads on"
    );
    let reopened = branch.stack().perform(&operator).await;
    assert!(
        matches!(&reopened, Err(CommitError::InvalidPlacement { .. })),
        "{:?}",
        reopened.err()
    );
    Ok(())
}

/// `Stack::declare` with a declaration naming no type of layer holds
/// nothing, and a later declaration is built as ever.
#[dialog_common::test]
async fn a_declaration_naming_no_type_of_layer_is_not_held() -> Result<()> {
    let (operator, _repo, branch) = primary(&[], &[]).await?;
    let stack = branch.stack().perform(&operator).await?;
    let mut bogus = Changes::new();
    dialog_query::the!("dialog.layer/type")
        .of(entity("session:z"))
        .is(entity("weird:"))
        .assert(&mut bogus);
    stack.declare(bogus);
    assert!(stack.declared().is_empty(), "not held");
    stack.declare(LayerDeclaration::new(late(), LayerType::Session));
    assert!(stack.layers().contains(&late()), "a later one is built");
    stack
        .assert(title_at(&entity("doc:1"), "x", &late()))
        .perform(&operator)
        .await?;
    Ok(())
}

/// A read pinned at a head the primary has since left (a poll or a
/// query that began before a dispatch published) does not move the
/// resolution back: the layer declared since stays, with its rows.
#[dialog_common::test]
async fn a_read_at_an_older_head_does_not_rewind_the_layers() -> Result<()> {
    let (operator, _repo, branch) = primary(&[], &[]).await?;
    let stack = branch.stack().perform(&operator).await?;
    let older = stack.primary().revision();
    stack
        .assert(LayerDeclaration::new(late(), LayerType::Session))
        .perform(&operator)
        .await?;
    let doc = entity("doc:1");
    stack
        .assert(title_at(&doc, "kept", &late()))
        .perform(&operator)
        .await?;
    let generation = stack.generation();
    stack.resolve_at(older.as_ref(), &operator).await?;
    assert!(stack.layers().contains(&late()), "still held");
    assert_eq!(stack.generation(), generation, "nothing rebuilt");
    let now = stack.primary().revision();
    stack.resolve_at(now.as_ref(), &operator).await?;
    assert_eq!(
        fresh_claims(&stack, &operator, titles_in(&late())).await?,
        vec![row(&doc, "kept")],
        "its rows survive"
    );
    Ok(())
}

/// A commit on a branch with no stack, stimulating a rule whose head
/// names a layer the branch does not hold, lands, and the head does not
/// (on main the commit was refused with `UnboundLayer`).
#[dialog_common::test]
async fn a_bare_branch_commit_lands_and_the_rule_into_a_missing_layer_does_not_fire() -> Result<()>
{
    let (operator, _repo, branch) = ruled(copy_into(&late())?).await?;
    let head = branch.revision();
    let doc = entity("doc:1");
    branch
        .transaction()
        .assert(title(&doc, "t"))
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    assert_ne!(branch.revision(), head);
    let titles: Vec<Claim> = branch
        .query()
        .select(titles(None))
        .perform(&operator)
        .try_vec()
        .await?;
    let copies: Vec<Claim> = branch
        .query()
        .select(rows_of("doc/copy", None))
        .perform(&operator)
        .try_vec()
        .await?;
    assert_eq!(claims(&titles), vec![row(&doc, "t")]);
    assert!(copies.is_empty());
    Ok(())
}

/// A head with one cell in a missing layer and one in the primary does
/// not fire at all; once the layer is declared, both cells land.
#[dialog_common::test]
async fn a_head_with_one_cell_in_a_missing_layer_drops_every_cell() -> Result<()> {
    let (operator, _repo, branch) = ruled(copy_and_mark(&late())?).await?;
    let stack = branch.stack().perform(&operator).await?;
    let mut marks = stack.subscribe(rows_of("doc/mark", None));
    stack.settle(&operator).await?;
    marks.poll();
    stack
        .assert(title(&entity("doc:1"), "early"))
        .perform(&operator)
        .await?;
    assert!(
        fresh_claims(&stack, &operator, rows_of("doc/mark", None))
            .await?
            .is_empty()
    );
    assert!(
        fresh_claims(&stack, &operator, rows_of("doc/copy", None))
            .await?
            .is_empty()
    );
    stack.declare(LayerDeclaration::new(late(), LayerType::Session));
    let doc = entity("doc:2");
    stack.assert(title(&doc, "late")).perform(&operator).await?;
    assert_eq!(
        fresh_claims(&stack, &operator, rows_of("doc/mark", None)).await?,
        vec![row(&doc, "late")]
    );
    assert_eq!(
        fresh_claims(&stack, &operator, rows_of("doc/copy", None)).await?,
        vec![row(&doc, "late")]
    );
    stack.settle(&operator).await?;
    assert_eq!(
        spell(&marks.poll(), claims),
        asserting(&[row(&doc, "late")])
    );
    Ok(())
}

/// A rule whose head names a missing layer is not retroactive: a title
/// asserted before the layer existed is not copied into it once it
/// does; a title asserted after is.
#[dialog_common::test]
async fn a_rule_into_a_missing_layer_is_not_retroactive() -> Result<()> {
    let (operator, _repo, branch) = ruled(copy_into(&late())?).await?;
    let stack = branch.stack().perform(&operator).await?;
    let doc = entity("doc:1");
    stack
        .assert(title(&doc, "early"))
        .perform(&operator)
        .await?;
    stack.declare(LayerDeclaration::new(late(), LayerType::Session));
    let mut copies = stack.subscribe(rows_of("doc/copy", Some(&late())));
    stack.settle(&operator).await?;
    assert_eq!(spell(&copies.poll(), claims), asserting(&[]));
    stack
        .assert(Changes::new())
        .retract(title(&doc, "early"))
        .perform(&operator)
        .await?;
    stack.settle(&operator).await?;
    assert!(copies.poll().is_empty());
    stack
        .assert(title(&doc, "again"))
        .perform(&operator)
        .await?;
    stack.settle(&operator).await?;
    assert_eq!(
        spell(&copies.poll(), claims),
        asserting(&[row(&doc, "again")])
    );
    Ok(())
}

/// Declare, undeclare and declare again in the primary's session store
/// under live subscriptions: one delta each, and a layer declared again
/// holds nothing of the dropped one.
#[dialog_common::test]
async fn a_layer_declared_undeclared_and_declared_again_in_the_session_store() -> Result<()> {
    let (operator, _repo, branch) = primary(&[], &[]).await?;
    let stack = branch.stack().perform(&operator).await?;
    let doc = entity("doc:1");
    let mut named = stack.subscribe(titles_in(&late()));
    let mut none = stack.subscribe(titles(None));
    let mut variable = stack.subscribe(titles(Some(Term::var("w"))));
    stack.settle(&operator).await?;
    named.poll();
    none.poll();
    variable.poll();
    let x = row(&doc, "x");
    let z = row(&doc, "z");

    branch
        .overlay()
        .assert(LayerDeclaration::new(late(), LayerType::Session))?;
    stack
        .assert(title_at(&doc, "x", &late()))
        .perform(&operator)
        .await?;
    stack.settle(&operator).await?;
    for reader in [&mut named, &mut none, &mut variable] {
        assert_eq!(spell(&reader.poll(), claims), asserting(from_ref(&x)));
    }
    stack.schedule_poll();
    stack.settle(&operator).await?;
    for reader in [&mut named, &mut none, &mut variable] {
        assert!(reader.poll().is_empty(), "converged in one poll");
    }

    branch
        .overlay()
        .retract(LayerDeclaration::new(late(), LayerType::Session))?;
    stack.schedule_poll();
    stack.settle(&operator).await?;
    for reader in [&mut named, &mut none, &mut variable] {
        assert_eq!(spell(&reader.poll(), claims), retracting(from_ref(&x)));
    }
    let refused = stack
        .assert(title_at(&doc, "y", &late()))
        .perform(&operator)
        .await;
    assert!(
        matches!(&refused, Err(CommitError::UnboundLayer { layer, .. }) if *layer == late().to_string())
    );

    branch
        .overlay()
        .assert(LayerDeclaration::new(late(), LayerType::Session))?;
    stack.schedule_poll();
    stack.settle(&operator).await?;
    for reader in [&mut named, &mut none, &mut variable] {
        assert!(
            reader.poll().iter().all(|delta| delta.asserted.is_empty()),
            "nothing of the dropped layer"
        );
    }
    stack
        .assert(title_at(&doc, "z", &late()))
        .perform(&operator)
        .await?;
    stack.settle(&operator).await?;
    for reader in [&mut named, &mut none, &mut variable] {
        assert_eq!(spell(&reader.poll(), claims), asserting(from_ref(&z)));
    }
    Ok(())
}

/// Two stacks on one handle: one declares a durable layer by a dispatch
/// and writes into it; the other's subscriptions, created before, see
/// it on the first poll the embedder schedules, and only once.
#[dialog_common::test]
async fn a_durable_layer_declared_by_another_stack_on_the_same_handle() -> Result<()> {
    let (operator, _repo, branch) = primary(&[], &[]).await?;
    let watcher = branch.stack().perform(&operator).await?;
    let writer = branch.stack().perform(&operator).await?;
    let layer = entity("memory:shared");
    let doc = entity("doc:1");
    let mut named = watcher.subscribe(titles_in(&layer));
    let mut none = watcher.subscribe(titles(None));
    watcher.settle(&operator).await?;
    named.poll();
    none.poll();
    writer
        .assert(LayerDeclaration::new(layer.clone(), LayerType::Branch))
        .perform(&operator)
        .await?;
    writer
        .assert(title_at(&doc, "shared", &layer))
        .perform(&operator)
        .await?;
    watcher.schedule_poll();
    watcher.settle(&operator).await?;
    let rows = asserting(&[row(&doc, "shared")]);
    assert_eq!(spell(&named.poll(), claims), rows);
    assert_eq!(spell(&none.poll(), claims), rows);
    watcher.schedule_poll();
    watcher.settle(&operator).await?;
    assert!(named.poll().is_empty());
    assert!(none.poll().is_empty());
    assert_eq!(
        fresh_claims(&watcher, &operator, titles_in(&layer)).await?,
        vec![row(&doc, "shared")]
    );
    Ok(())
}

/// A direct write into a layer nothing declares, on `operator`'s
/// storage: refused with exactly `UnboundLayer`, nothing committed,
/// nothing in any layer.
async fn refused<S: dialog_peer::PeerSpace>(
    operator: &dialog_peer::Peer<S, dialog_peer::Session>,
    peer: &dialog_peer::Peer<S>,
) -> Result<()>
where
    dialog_peer::Peer<S, dialog_peer::Session>: crate::OpenStackEnv + Clone + 'static,
{
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    branch
        .transaction()
        .assert(LayerDeclaration::new(a(), LayerType::Session))
        .commit()
        .publish()
        .perform(operator)
        .await?;
    branch.refresh(operator).await?;
    let stack = branch.stack().perform(operator).await?;
    let head = stack.primary().revision();
    let doc = entity("doc:1");
    let nope = entity("session:nope");
    let write = stack
        .assert(title(&doc, "primary"))
        .assert(title_at(&doc, "held", &a()))
        .assert(title_at(&doc, "nowhere", &nope))
        .perform(operator)
        .await;
    assert!(
        matches!(&write, Err(CommitError::UnboundLayer { layer, .. }) if *layer == nope.to_string())
    );
    assert_eq!(stack.primary().revision(), head);
    let rows: Vec<Claim> = stack
        .query()
        .select(titles(None))
        .perform(operator)
        .try_vec()
        .await?;
    assert!(rows.is_empty(), "nothing written: {:?}", claims(&rows));
    assert!(
        stack
            .layer(&a())
            .and_then(|layer| layer.ephemeral().map(|memory| memory.is_empty()))
            .unwrap_or(false)
    );
    Ok(())
}

#[dialog_common::test]
async fn a_direct_write_into_a_missing_layer_is_refused() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    refused(&operator, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn a_direct_write_into_a_missing_layer_is_refused_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, peer) = filesystem_session_with_peer(root.path()).await?;
    refused(&operator, &peer).await
}
