//! Review probe for #2066: a step that fails before its pull.
use super::*;
use crate::{ReplicateError, Replicated};
use futures_util::StreamExt as _;

const DL: Download = Download::MinimalRanges;
fn name(at: usize) -> Entity {
    format!("memory:l{at}").parse().expect("an entity")
}
fn note_in(text: &str, layer: usize) -> impl Statement + use<> {
    dialog_query::the!("doc/note")
        .of("doc:1".parse::<Entity>().expect("an entity"))
        .is(text.to_string())
        .at(name(layer))
}
async fn two<S: PeerSpace>(
    env: &Peer<S, Session>,
    peer: &Peer<S>,
    layers: usize,
) -> Result<(Stack, Stack)> {
    let repo = test_repo(env, peer).await;
    let upstream = repo.branch("upstream").open().perform(env).await?;
    let mut stacks = Vec::new();
    for who in ["theirs", "ours"] {
        let branch = repo.branch(who).open().perform(env).await?;
        branch.set_upstream(&upstream).perform(env).await?;
        let mut transaction = branch.transaction();
        for at in 0..layers {
            transaction = transaction.assert(LayerDeclaration::new(name(at), LayerType::Branch));
        }
        transaction.commit().publish().perform(env).await?;
        branch.refresh(env).await?;
        let stack = branch.stack().perform(env).await?;
        for at in 0..layers {
            stack.assert(note_in(who, at)).perform(env).await?;
        }
        if who == "theirs" {
            branch.push().perform(env).await?;
        }
        stacks.push(stack);
    }
    let ours = stacks.pop().expect("two");
    Ok((ours, stacks.pop().expect("two")))
}

/// The first step cannot read where the layers stand; the storage answers
/// again at once, and nothing more comes: is what the upstream has ever pulled?
#[dialog_common::test]
async fn zr_begin() -> Result<()> {
    use crate::helpers::Failing;
    let (s, p) = test_session_with_peer().await;
    for of in ["branch", "stack"] {
        let (ours, theirs) = two(&s, &p, 1).await?;
        let _ = &theirs;
        let head = ours.primary().revision().expect("a head");
        let env = Failing::new(s.clone());
        env.fail(dialog_common::Blake3Hash::from(*head.tree.hash()));
        let mut told = Vec::new();
        let mut one = |item: &Option<Option<Result<Replicated, ReplicateError>>>| match item {
            None => told.push("nothing in 12 s".to_string()),
            Some(item) => told.push(format!("{item:?}").chars().take(150).collect()),
        };
        macro_rules! run {
            ($events:expr) => {{
                let mut events = Box::pin($events);
                let first = tokio::time::timeout(std::time::Duration::from_secs(12), events.next())
                    .await
                    .ok();
                one(&first);
                env.heal();
                for _ in 0..3 {
                    let next =
                        tokio::time::timeout(std::time::Duration::from_secs(12), events.next())
                            .await
                            .ok();
                    one(&next);
                    if next.is_none() {
                        break;
                    }
                }
            }};
        }
        if of == "stack" {
            run!(ours.replicate(DL).pull().perform(&env))
        } else {
            run!(ours.primary().replicate(DL).pull().perform(&env))
        }
        println!(
            "ZG begin {of}: failed {} moved {} told {told:#?}",
            env.failed(),
            ours.primary().revision() != Some(head.clone())
        );
        assert!(
            ours.primary().revision() != Some(head),
            "{of}: pulled once storage answers again"
        );
    }
    Ok(())
}
