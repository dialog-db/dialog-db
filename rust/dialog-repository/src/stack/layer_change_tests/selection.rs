//! A selection of a layer the stack does not hold: refused where it is
//! made, and a write or a rule head routed by a selection the stack has
//! since stopped holding refused as on main.

use super::*;
#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;

fn late() -> Entity {
    entity("session:late")
}

/// The rows of the `dialog.session/layer` cell the stack's own layer
/// holds.
fn selection_rows(stack: &Stack) -> Vec<dialog_corpus::Value> {
    stack
        .own()
        .scan(
            &dialog_corpus::Selector::new()
                .the(crate::selection_attr())
                .of(session_layer()),
        )
        .into_iter()
        .map(|fact| fact.is)
        .collect()
}

/// `doc/mark(e) := t :- doc/title(e) = t`: a rule whose head names no
/// layer, so it follows the selection.
fn mark_rule() -> Result<dialog_query::InductiveRule> {
    Ok(serde_json::from_value(serde_json::json!({
        "assert!": { "with": { "mark": { "the": "doc/mark", "as": "Text" } } },
        "when": [{
            "assert": { "with": { "title": { "the": "doc/title", "as": "Text" } } },
            "where": {
                "this": { "?": { "name": "this" } },
                "title": { "?": { "name": "mark" } }
            }
        }]
    }))?)
}

/// A stack on `operator`'s storage, on a branch holding `rule` if any,
/// with `session:a` declared.
async fn opened<S: dialog_peer::PeerSpace>(
    operator: &dialog_peer::Peer<S, dialog_peer::Session>,
    peer: &dialog_peer::Peer<S>,
    rule: Option<dialog_query::InductiveRule>,
) -> Result<Stack>
where
    dialog_peer::Peer<S, dialog_peer::Session>: crate::OpenStackEnv + Clone + 'static,
{
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    let mut transaction = branch
        .transaction()
        .assert(LayerDeclaration::new(a(), LayerType::Session));
    if let Some(rule) = rule {
        transaction = transaction.assert(rule);
    }
    transaction.commit().publish().perform(operator).await?;
    branch.refresh(operator).await?;
    Ok(branch.stack().perform(operator).await?)
}

/// Selecting a layer the stack does not hold is refused with exactly
/// `UnboundLayer` naming it: the selection is unchanged, no selection
/// row is written and the primary does not move. Selecting a layer it
/// holds, `MEMORY`, and clearing the selection are accepted.
async fn selecting_a_missing_layer<S: dialog_peer::PeerSpace>(
    operator: &dialog_peer::Peer<S, dialog_peer::Session>,
    peer: &dialog_peer::Peer<S>,
) -> Result<()>
where
    dialog_peer::Peer<S, dialog_peer::Session>: crate::OpenStackEnv + Clone + 'static,
{
    let stack = opened(operator, peer, None).await?;
    let nope = entity("session:nope");
    let head = stack.primary().revision();
    let refused = stack.select(Some(nope.clone())).perform(operator).await;
    assert!(
        matches!(&refused, Err(CommitError::UnboundLayer { attribute, layer })
            if *attribute == crate::selection_attr().to_string() && *layer == nope.to_string())
    );
    assert_eq!(stack.selected(), None);
    assert!(selection_rows(&stack).is_empty(), "no selection row");
    assert_eq!(stack.primary().revision(), head);

    stack.select(Some(a())).perform(operator).await?;
    assert_eq!(stack.selected(), Some(a()));
    let refused = stack.select(Some(nope.clone())).perform(operator).await;
    assert!(
        matches!(&refused, Err(CommitError::UnboundLayer { layer, .. }) if *layer == nope.to_string())
    );
    assert_eq!(stack.selected(), Some(a()), "the selection is unchanged");
    assert_eq!(
        selection_rows(&stack),
        vec![dialog_corpus::Value::Entity(a())]
    );

    stack
        .select(Some(crate::memory_layer()))
        .perform(operator)
        .await?;
    assert_eq!(stack.selected(), Some(crate::memory_layer()));
    stack.select(None).perform(operator).await?;
    assert_eq!(stack.selected(), None);
    Ok(())
}

#[dialog_common::test]
async fn selecting_a_layer_the_stack_does_not_hold_is_refused() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    selecting_a_missing_layer(&operator, &peer).await
}

/// [`selecting_a_layer_the_stack_does_not_hold_is_refused`] on the
/// filesystem provider; wasm has none and runs the volatile one.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn selecting_a_layer_the_stack_does_not_hold_is_refused_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, peer) = filesystem_session_with_peer(root.path()).await?;
    selecting_a_missing_layer(&operator, &peer).await
}

/// A layer selected while held, then undeclared: a rule head naming no
/// layer, which the selection routes there, refuses the dispatch with
/// exactly `UnboundLayer`, as on main, and so does a write of the
/// dispatch's own naming no layer. Nothing is written and the primary
/// does not move. A head whose own descriptor names a missing layer
/// does not fire instead (`lifecycle`, `q8_*`).
async fn a_selection_undeclared_since<S: dialog_peer::PeerSpace>(
    operator: &dialog_peer::Peer<S, dialog_peer::Session>,
    peer: &dialog_peer::Peer<S>,
) -> Result<()>
where
    dialog_peer::Peer<S, dialog_peer::Session>: crate::OpenStackEnv + Clone + 'static,
{
    let stack = opened(operator, peer, Some(mark_rule()?)).await?;
    stack.declare(LayerDeclaration::new(late(), LayerType::Session));
    stack.select(Some(late())).perform(operator).await?;
    let first = entity("doc:1");
    stack
        .assert(title_at(&first, "t", &crate::memory_layer()))
        .perform(operator)
        .await?;
    let marks = || rows_of_mark(&stack, operator);
    assert_eq!(marks().await?, vec![row(&first, "t")], "marked in late");

    let mut undeclared = Changes::new();
    LayerDeclaration::new(late(), LayerType::Session).retract(&mut undeclared);
    stack.declare(undeclared);
    assert!(!stack.layers().contains(&late()));
    assert_eq!(stack.selected(), Some(late()), "the row stays");

    let head = stack.primary().revision();
    let second = entity("doc:2");
    let refused = stack
        .assert(title_at(&second, "t", &crate::memory_layer()))
        .perform(operator)
        .await;
    assert!(
        matches!(&refused, Err(CommitError::UnboundLayer { attribute, layer })
            if attribute == "doc/mark" && *layer == late().to_string()),
        "{refused:?}"
    );
    let refused = stack.assert(title(&second, "t")).perform(operator).await;
    assert!(
        matches!(&refused, Err(CommitError::UnboundLayer { attribute, layer })
            if attribute == "doc/title" && *layer == late().to_string()),
        "{refused:?}"
    );
    assert_eq!(stack.primary().revision(), head, "nothing committed");
    let titles: Vec<Claim> = stack
        .query()
        .select(titles(None))
        .perform(operator)
        .try_vec()
        .await?;
    assert_eq!(claims(&titles), vec![row(&first, "t")], "no second title");
    assert!(
        marks().await?.is_empty(),
        "late is dropped, no mark anywhere"
    );
    Ok(())
}

/// Every `doc/mark` row the stack reads, in any layer.
async fn rows_of_mark<S: dialog_peer::PeerSpace>(
    stack: &Stack,
    operator: &dialog_peer::Peer<S, dialog_peer::Session>,
) -> Result<Vec<String>>
where
    dialog_peer::Peer<S, dialog_peer::Session>: crate::OpenStackEnv + Clone + 'static,
{
    let query = AttributeQuery::from(
        Term::<QueryRelation>::from(QueryRelation::from(
            "doc/mark".parse::<dialog_corpus::Relation>()?,
        ))
        .of(Term::<Entity>::var("doc"))
        .is(Term::<String>::var("text")),
    );
    let rows: Vec<Claim> = stack
        .query()
        .select(query)
        .perform(operator)
        .try_vec()
        .await?;
    Ok(claims(&rows))
}

#[dialog_common::test]
async fn a_head_following_a_selection_undeclared_since_is_refused() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    a_selection_undeclared_since(&operator, &peer).await
}

/// [`a_head_following_a_selection_undeclared_since_is_refused`] on the
/// filesystem provider; wasm has none and runs the volatile one.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn a_head_following_a_selection_undeclared_since_is_refused_on_the_filesystem() -> Result<()>
{
    let root = tempfile::tempdir()?;
    let (operator, peer) = filesystem_session_with_peer(root.path()).await?;
    a_selection_undeclared_since(&operator, &peer).await
}
