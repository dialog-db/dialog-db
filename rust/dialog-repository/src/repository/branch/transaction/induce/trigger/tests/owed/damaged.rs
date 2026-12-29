//! A peer leaves a head no head writes at the remote (#1864) while an effect
//! waits here for a layer that does not read (#1598): the effect goes on
//! waiting through the pull and the push that put it right, and fires once.

use super::behind::{commit_without, root};
use super::waits::{after, holding, waiting};
use super::*;
use crate::repository::branch::damaged_tests::damaged;
use crate::repository::branch::malformed_tests::{EVERY, Forged, Malformed};
use crate::repository::branch::twin_tests::{Disk, World, volatile};
use crate::{RepositoryExt as _, WaitingEffect};

#[cfg(not(target_arch = "wasm32"))]
use crate::repository::branch::twin_tests::directory;

/// What the peer leaves where the remote's head is.
#[derive(Clone, Copy, Debug)]
enum Left {
    /// The head of [`damaged`] at this place.
    Damaged(usize),
    /// A signed head whose context does not read. Where a record it rests on
    /// is damaged too, nothing tells what the head has seen.
    Malformed(Malformed, Option<Forged>),
}

/// When the layer is back.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Back {
    /// Before what the peer wrote is read here through a sound head.
    First,
    /// After it.
    Last,
}

/// We save two triggers while a layer is away, and push. The peer takes one of
/// them back, writes another, and leaves a head at the remote that is not
/// sound, while we write on. We pull and push, with the layer still away.
async fn waits_on<S: PeerSpace, F: AsyncFn() -> Result<Disk<S>>>(disk: F) -> Result<()> {
    let mut every: Vec<Left> = [0, 3, 6, 9].map(Left::Damaged).to_vec();
    for how in EVERY {
        every.push(Left::Malformed(how, None));
        every.push(Left::Malformed(how, Some(Forged::Gone)));
    }
    for left in every {
        for back in [Back::First, Back::Last] {
            let case = format!("{left:?}, the layer back {back:?}");
            let world = World::new(1).await?;
            let us = world.replica("us", disk().await?).await?;
            let peer = world.replica("peer", disk().await?).await?;
            let session = &us.session;
            let space = session.space("notes".to_string()).open();
            let repo = space.perform(session).await?;
            let minted = mint_apart(&repo, session, "rows", note("doc:30")?).await?;
            let effects = vec![effect(None, None)?];
            holding(&repo, session, "main", effects, &minted).await?;

            let away = [(root(&minted), Fault::Away)];
            let without = async |changes| -> Result<()> {
                commit_without(&repo, session, "main", &away, changes).await?;
                us.branch.refresh(session).await?;
                Ok(())
            };
            let expected = |layers: &[&str]| -> Result<Vec<WaitingEffect>> {
                let layers = layers.iter().map(|layer| Ok(layer.parse()?));
                let layers = layers.collect::<Result<Vec<Entity>>>()?;
                let named = Some(effect(None, None)?.this());
                let held = [(named, PRIMARY), (None, OTHER)].into_iter();
                held.map(|(effect, held_in)| {
                    Ok(WaitingEffect {
                        effect,
                        held_in: held_in.parse()?,
                        layers: layers.clone(),
                    })
                })
                .collect()
            };
            let still = async |at: &str| -> Result<()> {
                let waits = waiting(&repo, session, "main", &away).await?;
                assert_eq!(waits, expected(&[OTHER])?, "{case}: {at}");
                Ok(())
            };
            without(done(&["doc:1", "doc:3"])?).await?;
            still("saved").await?;
            us.push(0).await?;

            peer.pull(0).await?;
            let base = peer.branch.revision().expect("our head").version();
            let mut theirs = done(&["doc:2"])?;
            let taken = Value::String("a".into());
            theirs.dissociate("cmd/done".parse()?, "doc:3".parse()?, taken);
            arrive(&peer.branch, &peer.session, theirs).await?;
            peer.branch.refresh(&peer.session).await?;
            let aside = match left {
                Left::Damaged(at) => {
                    peer.push(0).await?;
                    peer.plant(damaged(&peer).await?.swap_remove(at).1).await?;
                    true
                }
                Left::Malformed(how, record) => {
                    if let Some(forged) = record {
                        peer.forget(base, forged).await?;
                    }
                    peer.malform(how).await?;
                    peer.push(0).await?;
                    record.is_some()
                }
            };
            without(note("doc:7")?).await?;

            let pulled = us.pull(0).await?;
            assert_eq!(pulled.is_none(), aside, "{case}: {pulled:?}");
            let reported = us.branch.heads_set_aside().len();
            assert_eq!(reported, usize::from(aside), "{case}: reported");
            still("pulled").await?;
            us.push(0).await?;
            assert_eq!(us.branch.heads_set_aside(), vec![], "{case}: settled");
            still("pushed").await?;

            let (one, two, three) = (row("doc:1", "a"), row("doc:2", "a"), row("doc:3", "a"));
            let mut fires = Vec::new();
            if back == Back::First {
                HeldCaches::of(session).clear();
                fires.extend(after(&us.branch, session).await?.concat());
                // What the peer wrote is not here yet where its head was set
                // aside, its retraction neither.
                let here = if aside { [&one, &three] } else { [&one, &two] };
                assert_eq!(fires.iter().collect::<Vec<_>>(), here, "{case}: back");
            }
            peer.sync(0).await?;
            us.branch.refresh(session).await?;
            us.sync(0).await?;
            if back == Back::Last {
                still("the peer's writes are here").await?;
                HeldCaches::of(session).clear();
            }
            fires.extend(after(&us.branch, session).await?.concat());
            fires.sort();
            let all = match back {
                Back::First if aside => vec![one, two, three],
                _ => vec![one, two],
            };
            assert_eq!(fires, all, "{case}: each once");
            assert_eq!(waiting(&repo, session, "main", &[]).await?, [], "{case}");
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_waits_on_through_a_damaged_head_at_the_remote() -> Result<()> {
    waits_on(volatile).await
}

/// Native only: in the browser a replica is kept in IndexedDB and OPFS, and
/// the web run of `it_waits_on_through_a_damaged_head_at_the_remote` pins the
/// same there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_waits_on_through_a_damaged_head_on_a_filesystem_replica() -> Result<()> {
    let root = tempfile::tempdir()?;
    waits_on(async || directory(&root).await).await
}
