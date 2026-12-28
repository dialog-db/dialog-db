//! Review probe for #2066: a pull by another handle that lands as a merge ends.
use super::*;
use std::sync::atomic::{AtomicBool, Ordering};

async fn runs<S: PeerSpace>(
    env: &Peer<S, Session>,
    peer: &Peer<S>,
    under: Under,
    label: &str,
) -> Result<()>
where
    Peer<S, Session>: Clone,
{
    let (mut fired, mut landed, mut stuck) = (0u64, 0u64, 0u64);
    for at in 1..400u64 {
        let (ours, theirs) = written_by_two(env, peer).await?;
        let interposing = Interposing::new(env.clone());
        let did = Arc::new(AtomicBool::new(false));
        let (one, two, flag) = (ours.clone(), theirs.clone(), did.clone());
        let own = env.clone();
        let beside = Arc::new(std::sync::Mutex::new(None));
        let handle = beside.clone();
        interposing.under(under, at, move |_| {
            Box::pin(async move {
                // Beside the write, whose writer holds the branch.
                *handle.lock().expect("a lock") = Some(tokio::spawn(async move {
                    two.assert(note("again"))
                        .perform(&own)
                        .await
                        .expect("theirs lands");
                    two.primary()
                        .push()
                        .perform(&own)
                        .await
                        .expect("theirs is pushed");
                    if let Ok(Some(_)) = one
                        .primary()
                        .pull(Download::MinimalRanges)
                        .perform(&own)
                        .await
                    {
                        flag.store(true, Ordering::SeqCst);
                    }
                }));
                for _ in 0..(at % 7) * 5 {
                    tokio::task::yield_now().await;
                }
            })
        });
        let mut merged = Merged::default();
        let step = Step {
            pull: Take::Upstreams,
            push: false,
            confirm: true,
            unsure: false,
            again: false,
        };
        let first = pass(
            &ours,
            &interposing,
            &step,
            true,
            &mut merged,
            &Download::MinimalRanges,
        )
        .await;
        interposing.disarm();
        if !interposing.fired() {
            break;
        }
        fired += 1;
        let ends = beside.lock().expect("a lock").take();
        if let Some(ends) = ends {
            ends.await.expect("it ends");
        }
        let pulled = did.load(Ordering::SeqCst);
        landed += u64::from(pulled);
        // Every upstream is watched and says nothing more: ticks, none of which pulls.
        let waits = merged.waits(&ours);
        for _ in 0..3 {
            tick(&ours, &mut merged, env).await;
        }
        let holds = held(&ours, env).await?;
        let anew = ours.primary().stack().perform(env).await?;
        let mut lines = 0;
        for text in ["again", "ours", "theirs"] {
            lines += usize::from(holds.iter().any(|row| row.contains(&format!("\"{text}\""))));
        }
        if pulled && lines < 3 {
            stuck += 1;
            println!(
                "ZG {label} at {at}: STUCK waits {waits} failed {} holds {holds:?} anew {:?} first {}",
                merged.failed.is_some(),
                held(&anew, env).await?,
                format!("{first:?}").chars().take(160).collect::<String>()
            );
        }
    }
    println!("ZG {label}: fired {fired} pulls landed {landed} stuck {stuck}");
    assert_eq!(stuck, 0, "{label}: pulls that landed and were never merged");
    Ok(())
}

#[dialog_common::test]
async fn zr_head() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    runs(&session, &peer, Under::NodeRead, "node").await?;
    runs(&session, &peer, Under::CellWrite, "cell write").await?;
    runs(&session, &peer, Under::CellTaken, "cell taken").await
}
