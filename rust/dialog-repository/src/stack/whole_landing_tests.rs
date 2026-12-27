//! A write into the branch and a memory layer shows in both at once: a poll
//! finds it in the branch and in the layer, or in neither
//! (dialog-db/dialog-db#1910).

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::future::pending;
use std::sync::Arc;

use anyhow::Result;
use dialog_corpus::{Changes, Entity, Statement as _};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::{Attribute, Concept, InductiveRule, Query, the};
use futures_util::future::{Either, select};
use parking_lot::Mutex;
use serde_json::json;
use tokio::sync::Notify;

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{Interposing, Under, test_repo};
use crate::{Delta, Subscription, session_layer};

/// A page's label (`page/label`), in the branch.
#[derive(Attribute, Clone, PartialEq)]
#[domain("page")]
pub struct Label(pub String);

/// A page's note (`page/note`), in a memory layer.
#[derive(Attribute, Clone, PartialEq)]
#[domain("page")]
pub struct Note(pub String);

/// A page with a label and a note.
#[derive(Concept, Debug, Clone, PartialEq)]
pub struct Page {
    /// The page.
    pub this: Entity,
    /// Its label.
    pub label: Label,
    /// Its note.
    pub note: Note,
}

fn page() -> Entity {
    "page:0".parse().expect("an entity")
}

/// `rows` with `delta` applied.
fn apply(rows: &mut Vec<Page>, delta: Option<Delta<Page>>) {
    let Some(delta) = delta else { return };
    rows.retain(|row| !delta.retracted.contains(row));
    rows.extend(delta.asserted);
}

/// Each row's label and note.
fn said(rows: &[Page]) -> Vec<(String, String)> {
    rows.iter()
        .map(|row| (row.label.0.clone(), row.note.0.clone()))
        .collect()
}

/// An effect that reads no layer: a commit that installs it writes what it
/// owes and what it has run over into cells of its own, around the head's.
fn effect() -> Result<InductiveRule> {
    Ok(serde_json::from_value(json!({
        "assert!": { "with": { "copy": {
            "the": "page/copy", "as": "text:", "cardinality": "one"
        } } },
        "when": [{
            "assert": { "with": { "title": { "the": "page/title", "as": "text:" } } },
            "where": {
                "this": { "?": { "name": "this" } },
                "title": { "?": { "name": "copy" } }
            }
        }]
    }))?)
}

/// One commit on a branch alone writes a label into the branch, takes a
/// note out of its session overlay and installs an effect. A poll runs as
/// each cell of the commit is written, in turn: it finds the head where it
/// was and the note there, or the head moved and the note gone.
#[dialog_common::test]
async fn it_shows_the_overlay_as_the_head_moves() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let mut met = Vec::new();
    for at in 1.. {
        let repo = test_repo(&session, &peer).await;
        let branch = repo.branch("main").open().perform(&session).await?;
        let label = |text: &str| Label::of(page()).is(text.to_string());
        let note = || the!("page/note").of(page()).is("a note".to_string());
        branch
            .transaction()
            .assert(label("old"))
            .commit()
            .publish()
            .perform(&session)
            .await?;
        let mut held = Changes::new();
        note().assert(&mut held);
        branch.overlay().apply(held)?;

        let mut live: Subscription<Query<Page>> = branch.subscribe(Query::<Page>::default());
        let mut rows = Vec::new();
        apply(&mut rows, live.poll(&session).await?);
        assert_eq!(said(&rows), [("old".into(), "a note".into())]);

        let env = Interposing::new(session.clone());
        let before = branch.revision();
        let polled = Arc::new(Mutex::new(None));
        let (under, found) = (branch.clone(), polled.clone());
        env.under(Under::CellWrite, at, move |session| {
            Box::pin(async move {
                let moved = under.revision() != before;
                let delta = live.poll(session).await.expect("the poll reads");
                apply(&mut rows, delta);
                *found.lock() = Some((moved, said(&rows)));
            })
        });
        let mut gone = Changes::new();
        note().retract(&mut gone);
        branch
            .transaction()
            .retract(label("old"))
            .assert(label("new"))
            .assert(gone)
            .assert(effect()?)
            .commit()
            .publish()
            .perform(&env)
            .await?;
        // Every cell the commit writes has had its poll.
        let Some((moved, rows)) = polled.lock().take() else {
            break;
        };
        let whole = match moved {
            true => Vec::new(),
            false => vec![("old".to_string(), "a note".to_string())],
        };
        assert_eq!(
            rows, whole,
            "under cell write {at}, the head moved: {moved}"
        );
        met.push(moved);
    }
    assert!(met.contains(&false) && met.contains(&true), "{met:?}");
    Ok(())
}

/// A commit to the primary lands while a poll reads what the head declares:
/// the poll answers as of the head it began at, and the next one finds the
/// commit. One that began again at each new head would last as long as its
/// writer.
#[dialog_common::test]
async fn it_answers_at_the_head_it_began_at() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let repo = test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    let stack = branch.stack().perform(&session).await?;
    let label = |text: &str| Label::of(page()).is(text.to_string());
    let mut note = Changes::new();
    the!("page/note")
        .of(page())
        .is("a note".to_string())
        .at(session_layer())
        .assert(&mut note);
    stack
        .assert(label("one"))
        .assert(note)
        .perform(&session)
        .await?;
    let mut live: Subscription<Query<Page>> = stack.subscription(Query::<Page>::default());
    let mut rows = Vec::new();
    apply(&mut rows, live.poll(&session).await?);
    assert_eq!(said(&rows), [("one".into(), "a note".into())]);

    // Past the stack, so the poll has the new head's declarations to read.
    let relabel = |from: &str, to: &str| {
        stack
            .primary()
            .transaction()
            .retract(label(from))
            .assert(label(to))
            .commit()
            .publish()
    };
    relabel("one", "two").perform(&session).await?;
    let env = Interposing::new(session.clone());
    let primary = stack.primary().clone();
    env.under(Under::NodeRead, 1, move |session| {
        Box::pin(async move {
            primary
                .transaction()
                .retract(Label::of(page()).is("two".to_string()))
                .assert(Label::of(page()).is("three".to_string()))
                .commit()
                .publish()
                .perform(session)
                .await
                .expect("the commit lands");
        })
    });
    apply(&mut rows, live.poll(&env).await?);
    assert!(env.fired(), "the commit landed under the poll");
    assert_eq!(said(&rows), [("two".into(), "a note".into())]);
    apply(&mut rows, live.poll(&session).await?);
    assert_eq!(said(&rows), [("three".into(), "a note".into())]);
    Ok(())
}

/// The write numbered `at`, into a label of the branch and a note of
/// `session:`, in the place of the ones before it.
fn numbered(at: usize) -> Changes {
    let mut changes = Changes::new();
    let label = |at: usize| the!("page/label").of(page()).is(at.to_string());
    let note = |at: usize| the!("page/note").of(page()).is(at.to_string());
    for last in at.saturating_sub(2)..at {
        label(last).retract(&mut changes);
        note(last).at(session_layer()).retract(&mut changes);
    }
    label(at).assert(&mut changes);
    note(at).at(session_layer()).assert(&mut changes);
    changes
}

/// What another caller of a stack does while a write waits to be answered.
#[derive(Clone, Copy, Debug)]
enum Meanwhile {
    /// Reads the head again.
    Refresh,
    /// Makes the next write.
    Write,
}

/// The store has taken a cell of a write and has not answered it, for each
/// cell in turn, when another caller of the stack reads the head again or
/// makes the next write. A poll there finds each write in the branch and in
/// the layer or in neither, and so does every later one: the first write,
/// answered last, does not land in the layer over the second
/// (dialog-db/dialog-db#1971).
async fn lands_two_writes_in_order<S: PeerSpace>(
    (session, peer): (Peer<S, Session>, Peer<S>),
) -> Result<()> {
    let mut wrong = Vec::new();
    for meanwhile in [Meanwhile::Refresh, Meanwhile::Write] {
        for at in 1.. {
            let repo = test_repo(&session, &peer).await;
            let branch = repo.branch("main").open().perform(&session).await?;
            let stack = branch.stack().perform(&session).await?;
            stack.assert(numbered(0)).perform(&session).await?;
            let mut live: Subscription<Query<Page>> = stack.subscription(Query::<Page>::default());
            let mut rows = Vec::new();
            apply(&mut rows, live.poll(&session).await?);

            let env = Interposing::new(session.clone());
            let kept = Arc::new(Mutex::new(None));
            let (other, held) = (stack.clone(), kept.clone());
            env.under(Under::CellTaken, at, move |session| {
                Box::pin(async move {
                    match meanwhile {
                        Meanwhile::Refresh => {
                            let head = other.primary();
                            head.refresh(session).await.expect("the head is read");
                        }
                        Meanwhile::Write => {
                            let next = other.assert(numbered(2)).perform(session).await;
                            next.expect("the second write lands");
                        }
                    }
                    let delta = live.poll(session).await.expect("the poll reads");
                    apply(&mut rows, delta);
                    *held.lock() = Some((live, said(&rows), rows));
                })
            });
            stack.assert(numbered(1)).perform(&env).await?;
            // Every cell the write puts has had its turn.
            let Some((mut live, under, mut rows)) = kept.lock().take() else {
                assert!(at > 1, "a write puts a cell");
                break;
            };
            apply(&mut rows, live.poll(&session).await?);
            let after = said(&rows);
            let mut anew = Vec::new();
            let mut fresh: Subscription<Query<Page>> = stack.subscription(Query::<Page>::default());
            apply(&mut anew, fresh.poll(&session).await?);
            let whole = |said: &[(String, String)]| said.len() == 1 && said[0].0 == said[0].1;
            if !whole(&under) || !whole(&after) || said(&anew) != after {
                wrong.push(format!(
                    "{meanwhile:?} under cell {at}: {under:?}, then {after:?}, anew {:?}",
                    said(&anew)
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

#[dialog_common::test]
async fn it_lands_two_writes_in_the_order_of_their_heads() -> Result<()> {
    lands_two_writes_in_order(test_session_with_peer().await).await
}

/// Native only: the web has no such provider, and
/// `it_lands_two_writes_in_the_order_of_their_heads` covers it.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_lands_two_writes_in_the_order_of_their_heads_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    lands_two_writes_in_order(filesystem_session_with_peer(root.path()).await?).await
}

/// A write is dropped at each cell it puts, in turn, before the store takes
/// it and after. Once the head is read again the write is in the branch and
/// in the layer or in neither, and the next write lands over it
/// (dialog-db/dialog-db#1972).
async fn leaves_a_dropped_write_whole<S: PeerSpace>(
    (session, peer): (Peer<S, Session>, Peer<S>),
) -> Result<()> {
    let (mut both, mut neither, mut wrong) = (0, 0, Vec::new());
    for under in [Under::CellWrite, Under::CellTaken] {
        for at in 1.. {
            let repo = test_repo(&session, &peer).await;
            let branch = repo.branch("main").open().perform(&session).await?;
            let stack = branch.stack().perform(&session).await?;
            stack.assert(numbered(0)).perform(&session).await?;

            let env = Interposing::new(session.clone());
            let stopped = Arc::new(Notify::new());
            let stop = stopped.clone();
            env.under(under, at, move |_| {
                Box::pin(async move {
                    stop.notify_one();
                    pending::<()>().await;
                })
            });
            let write = Box::pin(stack.assert(numbered(1)).perform(&env));
            // Every cell the write puts has had its turn.
            if let Either::Left((written, _)) = select(write, Box::pin(stopped.notified())).await {
                written?;
                assert!(at > 1, "a write puts a cell");
                break;
            }

            stack.primary().refresh(&session).await?;
            let read = async || -> Result<Vec<(String, String)>> {
                let mut rows = Vec::new();
                let mut live: Subscription<Query<Page>> =
                    stack.subscription(Query::<Page>::default());
                apply(&mut rows, live.poll(&session).await?);
                Ok(said(&rows))
            };
            let found = read().await?;
            let whole = |at: &str| [(at.to_string(), at.to_string())];
            if found == whole("1") {
                both += 1;
            } else if found == whole("0") {
                neither += 1;
            } else {
                wrong.push(format!("{under:?} {at}: {found:?}"));
            }
            stack.assert(numbered(2)).perform(&session).await?;
            let after = read().await?;
            if after != whole("2") {
                wrong.push(format!("{under:?} {at}, then the next: {after:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    assert!(
        both > 0 && neither > 0,
        "{both} in both, {neither} in neither"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_leaves_a_dropped_write_whole() -> Result<()> {
    leaves_a_dropped_write_whole(test_session_with_peer().await).await
}

/// Native only: the web has no such provider, and
/// `it_leaves_a_dropped_write_whole` covers it.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_leaves_a_dropped_write_whole_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    leaves_a_dropped_write_whole(filesystem_session_with_peer(root.path()).await?).await
}

/// One thread writes one number into a label of the branch and a note of
/// `session:`, again and again, while another polls: every answer holds one
/// number twice. Without the lock both are shown under, about one write in
/// twenty is met half done.
///
/// Native only: a web worker has one thread, where a poll comes between
/// only at an await, which `it_shows_the_overlay_as_the_head_moves` covers.
#[cfg(not(target_arch = "wasm32"))]
#[test]
fn it_shows_a_write_on_another_thread_whole() -> Result<()> {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::thread;

    use tokio::runtime::{Builder, Runtime};

    const WRITES: usize = 500;

    fn runtime() -> Result<Runtime> {
        Ok(Builder::new_current_thread().enable_all().build()?)
    }

    let (session, stack) = runtime()?.block_on(async {
        let (session, peer) = test_session_with_peer().await;
        let repo = test_repo(&session, &peer).await;
        let branch = repo.branch("main").open().perform(&session).await?;
        let stack = branch.stack().perform(&session).await?;
        stack.assert(numbered(0)).perform(&session).await?;
        anyhow::Ok((session, stack))
    })?;
    let mut live: Subscription<Query<Page>> = stack.subscription(Query::<Page>::default());
    let done = AtomicBool::new(false);
    let mixed = thread::scope(|scope| {
        let polls = scope.spawn(|| {
            runtime()?.block_on(async {
                let (mut rows, mut mixed) = (Vec::new(), Vec::new());
                loop {
                    let last = done.load(Ordering::SeqCst);
                    apply(&mut rows, live.poll(&session).await?);
                    let said = said(&rows);
                    if said.len() != 1 || said[0].0 != said[0].1 {
                        mixed.push(said);
                    }
                    if last {
                        return anyhow::Ok((mixed, rows));
                    }
                }
            })
        });
        let writes = runtime().and_then(|runtime| {
            runtime.block_on(async {
                for at in 1..=WRITES {
                    stack.assert(numbered(at)).perform(&session).await?;
                }
                anyhow::Ok(())
            })
        });
        done.store(true, Ordering::SeqCst);
        let polled = polls.join().expect("the polls end");
        writes.and(polled)
    })?;
    let (mixed, rows) = mixed;
    assert_eq!(mixed, Vec::<Vec<(String, String)>>::new());
    let last = WRITES.to_string();
    assert_eq!(said(&rows), [(last.clone(), last)]);
    Ok(())
}
