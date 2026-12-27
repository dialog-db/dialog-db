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
use dialog_query::query::Output as _;
use dialog_query::{
    Attribute, AttributeQuery, Concept, InductiveRule, Query, Relation, Term, Value, the,
};
use futures_util::future::{Either, select};
use parking_lot::Mutex;
use serde_json::json;
use tokio::sync::Notify;

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{Failing, Interposing, Refusal, Under, test_repo};
use crate::{
    CommitError, Delta, LayerDeclaration, LayerType, PublishError, Subscription, memory_layer,
    session_layer,
};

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
    /// Commits to the primary alone, past the stack.
    Primary,
}

/// The store has taken a cell of a write and has not answered it, for each
/// cell in turn, when another caller of the stack reads the head again or
/// makes the next write, through the stack or past it. A poll there finds
/// each write in the branch and in the layer, and so does every later one: the
/// first write, answered last, does not land in the layer over the second
/// (dialog-db/dialog-db#1971). The second is answered while the first still
/// waits, so it does not wait for it.
async fn lands_two_writes_in_order<S: PeerSpace>(
    (session, peer): (Peer<S, Session>, Peer<S>),
) -> Result<()> {
    let mut wrong = Vec::new();
    for meanwhile in [Meanwhile::Refresh, Meanwhile::Write, Meanwhile::Primary] {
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
                        Meanwhile::Primary => {
                            let next = other.primary().transact(async |transaction| {
                                let label = |at: &str| Label::of(page()).is(at.to_string());
                                let transaction = transaction.retract(label("0"));
                                let transaction = transaction.retract(label("1"));
                                Ok::<_, CommitError>(transaction.assert(label("2")))
                            });
                            let next = next.perform(session).await;
                            next.expect("the commit to the primary lands");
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
            // The write the store took is there, and what came after it.
            let (label, note) = match meanwhile {
                Meanwhile::Refresh => ("1", "1"),
                Meanwhile::Write => ("2", "2"),
                Meanwhile::Primary => ("2", "1"),
            };
            let expected = [(label.to_string(), note.to_string())];
            if under != expected || after != expected || said(&anew) != expected {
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

/// The store refuses a write from each set of tree nodes and from each cell
/// it puts on, in turn, or takes the cells and loses the answers. The write goes into
/// the branch, a durable layer and `session:`: once the head is read again it
/// is in all of them or in none, and in none where the tree of one of them
/// was refused. The next write lands over it.
#[dialog_common::test]
async fn it_leaves_a_refused_write_whole() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let durable: Entity = "memory:deep".parse()?;
    let deep = |at: usize| {
        let mut changes = numbered(at);
        let label = |at: usize| Label::of(page()).is(at.to_string());
        for last in at.saturating_sub(2)..at {
            label(last).at(durable.clone()).retract(&mut changes);
        }
        label(at).at(durable.clone()).assert(&mut changes);
        changes
    };
    let mut wrong = Vec::new();
    for refusal in [Refusal::Nodes, Refusal::Cell, Refusal::CellTaken] {
        for at in 1.. {
            let repo = test_repo(&session, &peer).await;
            let branch = repo.branch("main").open().perform(&session).await?;
            let declared = LayerDeclaration::new(durable.clone(), LayerType::Branch);
            let declared = branch.transaction().assert(declared);
            declared.commit().publish().perform(&session).await?;
            let stack = branch.stack().perform(&session).await?;
            stack.assert(deep(0)).perform(&session).await?;

            let env = Failing::new(session.clone());
            env.refuse(refusal, at);
            let written = stack.assert(deep(1)).perform(&env).await;
            // Every write of the kind has had its turn.
            if env.failed() == 0 {
                written?;
                assert!(at > 1, "a write puts one: {refusal:?}");
                break;
            }
            stack.primary().refresh(&session).await?;
            // The label where it stands in the branch and in the durable
            // layer, and the note.
            let read = async || -> Result<Vec<String>> {
                let mut found = Vec::new();
                for (the, layer) in [
                    (the!("page/label"), memory_layer()),
                    (the!("page/label"), durable.clone()),
                    (the!("page/note"), session_layer()),
                ] {
                    let asked = Term::<Relation>::from(the)
                        .of(Term::<Entity>::from(page()))
                        .is(Term::<String>::var("is"));
                    let asked = AttributeQuery::from(asked)
                        .with_layer(Term::Constant(Value::Entity(layer)));
                    let query = stack.query();
                    let rows = query.select(asked).perform(&session);
                    for row in rows.try_vec().await? {
                        let Value::String(is) = row.is else {
                            anyhow::bail!("a text, not {:?}", row.is);
                        };
                        found.push(is);
                    }
                }
                Ok(found)
            };
            let found = read().await?;
            let whole = |at: &str| found == [at, at, at];
            let landed = match &written {
                // What was said to be written is.
                Ok(_) => whole("1"),
                // A tree refused names nothing, and a cell refused may be one
                // written once the head moved.
                Err(_) => whole("0") || (refusal != Refusal::Nodes && whole("1")),
            };
            if !landed {
                wrong.push(format!("{refusal:?} {at}, answered {written:?}: {found:?}"));
            }
            stack.assert(deep(2)).perform(&session).await?;
            let after = read().await?;
            if after != ["2", "2", "2"] {
                wrong.push(format!("{refusal:?} {at}, then the next: {after:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// Two and four threads write through one stack while another polls. Every
/// write puts who made it into a label of the branch and a note of
/// `session:`: every answer holds the same in both, and so does what is left.
/// Where a write answered last landed last, up to a hundred answers of two
/// thousand writes did not.
///
/// Native only: a web worker has one thread, where a second write comes
/// between only at an await, which
/// `it_lands_two_writes_in_the_order_of_their_heads` covers.
#[cfg(not(target_arch = "wasm32"))]
#[test]
fn it_shows_the_writes_of_many_threads_whole() -> Result<()> {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::thread;

    use dialog_query::Cardinality;
    use tokio::runtime::{Builder, Runtime};

    const WRITES: usize = 400;

    fn signed(by: usize, at: usize) -> Changes {
        let mut changes = Changes::new();
        for (the, layer) in [
            (the!("page/label"), None),
            (the!("page/note"), Some(session_layer())),
        ] {
            let said = the.of(page()).is(format!("{by}:{at}"));
            let said = said.cardinality(Cardinality::One);
            match layer {
                Some(layer) => said.at(layer).assert(&mut changes),
                None => said.assert(&mut changes),
            }
        }
        changes
    }
    fn runtime() -> Result<Runtime> {
        Ok(Builder::new_current_thread().enable_all().build()?)
    }

    for writers in [2, 4] {
        let (session, stack) = runtime()?.block_on(async {
            let (session, peer) = test_session_with_peer().await;
            let repo = test_repo(&session, &peer).await;
            let branch = repo.branch("main").open().perform(&session).await?;
            let stack = branch.stack().perform(&session).await?;
            stack.assert(signed(writers, 0)).perform(&session).await?;
            anyhow::Ok((session, stack))
        })?;
        let mut live: Subscription<Query<Page>> = stack.subscription(Query::<Page>::default());
        let left = AtomicUsize::new(writers);
        let write = |by: usize| -> Result<()> {
            runtime()?.block_on(async {
                for at in 0..WRITES / writers {
                    // A write that lost to others too often is made again.
                    while let Err(error) = stack.assert(signed(by, at)).perform(&session).await {
                        let lost = matches!(
                            error,
                            CommitError::Publish(PublishError::VersionMismatch { .. })
                        );
                        anyhow::ensure!(lost, "{error:?}");
                    }
                }
                Ok(())
            })
        };
        let mixed = thread::scope(|scope| {
            let polls = scope.spawn(|| {
                runtime()?.block_on(async {
                    let (mut rows, mut mixed) = (Vec::new(), Vec::new());
                    loop {
                        let last = left.load(Ordering::SeqCst) == 0;
                        apply(&mut rows, live.poll(&session).await?);
                        let said = said(&rows);
                        if said.len() != 1 || said[0].0 != said[0].1 {
                            mixed.push(said);
                        }
                        if last {
                            return anyhow::Ok(mixed);
                        }
                    }
                })
            });
            let (write, left) = (&write, &left);
            let writes: Vec<_> = (0..writers)
                .map(|by| {
                    scope.spawn(move || {
                        let written = write(by);
                        left.fetch_sub(1, Ordering::SeqCst);
                        written
                    })
                })
                .collect();
            for written in writes {
                written.join().expect("a writer ends")?;
            }
            polls.join().expect("the polls end")
        })?;
        assert_eq!(
            mixed,
            Vec::<Vec<(String, String)>>::new(),
            "{writers} writers"
        );
    }
    Ok(())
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

/// `label` in the branch and `note` in `session:`, each in the place of the last.
fn says(label: &str, note: &str) -> Changes {
    let one = dialog_query::Cardinality::One;
    let mut changes = Changes::new();
    let l = the!("page/label").of(page()).is(label.to_string());
    l.cardinality(one).assert(&mut changes);
    let n = the!("page/note").of(page()).is(note.to_string());
    n.cardinality(one).at(session_layer()).assert(&mut changes);
    changes
}

async fn seen<S: PeerSpace>(
    stack: &crate::Stack,
    session: &Peer<S, Session>,
) -> Result<Vec<(String, String)>> {
    let mut rows = Vec::new();
    let mut live: Subscription<Query<Page>> = stack.subscription(Query::<Page>::default());
    apply(&mut rows, live.poll(session).await?);
    Ok(said(&rows))
}

/// PROBE A: a write that failed or was dropped, then the same facts for the
/// branch with another note.
#[dialog_common::test]
async fn zz_a_the_write_made_again() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let mut wrong = Vec::new();
    for dropped in [true, false] {
        for at in 1.. {
            let repo = test_repo(&session, &peer).await;
            let branch = repo.branch("main").open().perform(&session).await?;
            let stack = branch.stack().perform(&session).await?;
            stack.assert(says("0", "0")).perform(&session).await?;
            if dropped {
                let env = Interposing::new(session.clone());
                let stopped = Arc::new(Notify::new());
                let stop = stopped.clone();
                env.under(Under::CellWrite, at, move |_| {
                    Box::pin(async move {
                        stop.notify_one();
                        pending::<()>().await;
                    })
                });
                let write = Box::pin(stack.assert(says("1", "first")).perform(&env));
                if let Either::Left(_) = select(write, Box::pin(stopped.notified())).await {
                    break;
                }
            } else {
                let env = Failing::new(session.clone());
                env.refuse(Refusal::Cell, at);
                let _ = stack.assert(says("1", "first")).perform(&env).await;
                if env.failed() == 0 {
                    break;
                }
            }
            stack.assert(says("1", "again")).perform(&session).await?;
            let then = seen(&stack, &session).await?;
            stack.primary().refresh(&session).await?;
            let after = seen(&stack, &session).await?;
            let want = [("1".to_string(), "again".to_string())];
            if then != want || after != want {
                wrong.push(format!(
                    "dropped {dropped}, cell {at}: {then:?}, read again {after:?}"
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// PROBE B: two writers of the same facts for the branch, another reads the head.
#[dialog_common::test]
async fn zz_b_a_refused_write_of_the_same_facts() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let mut wrong = Vec::new();
    for at in 1..6 {
        let repo = test_repo(&session, &peer).await;
        let branch = repo.branch("main").open().perform(&session).await?;
        let stack = branch.stack().perform(&session).await?;
        stack.assert(says("0", "0")).perform(&session).await?;
        let outer = Interposing::new(session.clone());
        let found = Arc::new(Mutex::new(Vec::new()));
        let (other, kept) = (stack.clone(), found.clone());
        outer.under(Under::CellWrite, at, move |session| {
            Box::pin(async move {
                // The second writer: its head is taken, and read by a third
                // before it is answered.
                for cell in 1..6 {
                    let env = Interposing::new(session.clone());
                    let (third, kept) = (other.clone(), kept.clone());
                    env.under(Under::CellTaken, cell, move |session| {
                        Box::pin(async move {
                            third.primary().refresh(session).await.expect("read");
                            let rows = seen(&third, session).await.expect("read");
                            kept.lock().push(rows);
                        })
                    });
                    if cell == 1 {
                        other
                            .assert(says("1", "second"))
                            .perform(&env)
                            .await
                            .expect("lands");
                    }
                }
                let rows = seen(&other, session).await.expect("read");
                kept.lock().push(rows);
            })
        });
        let first = stack.assert(says("1", "first")).perform(&outer).await;
        let left = seen(&stack, &session).await?;
        wrong.push(format!(
            "cell {at}: {:?}, first {:?}, left {left:?}",
            found.lock(),
            first.is_ok()
        ));
    }
    panic!("{}", wrong.join("\n"));
}

/// PROBE C: the branch opened twice. The first write waits for its answer; one
/// through the other handle builds on it; a third through the first stack lands.
#[dialog_common::test]
async fn zz_c_a_branch_opened_twice() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let mut wrong = Vec::new();
    for at in 1.. {
        let repo = test_repo(&session, &peer).await;
        let branch = repo.branch("main").open().perform(&session).await?;
        let stack = branch.stack().perform(&session).await?;
        stack.assert(says("0", "0")).perform(&session).await?;
        let env = Interposing::new(session.clone());
        let (other, twin) = (stack.clone(), repo.branch("main"));
        env.under(Under::CellTaken, at, move |session| {
            Box::pin(async move {
                let twin = twin.open().perform(session).await.expect("opens");
                let twin = twin.stack().perform(session).await.expect("opens");
                twin.assert(says("2", "2"))
                    .perform(session)
                    .await
                    .expect("lands");
                other
                    .assert(says("3", "3"))
                    .perform(session)
                    .await
                    .expect("lands");
            })
        });
        stack.assert(says("1", "1")).perform(&env).await?;
        if !env.fired() {
            break;
        }
        stack.primary().refresh(&session).await?;
        let after = seen(&stack, &session).await?;
        if after != [("3".to_string(), "3".to_string())] {
            wrong.push(format!("cell {at}: {after:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// PROBE D: a write into `session:` alone, of what it read in the branch,
/// overtaken at each cell it puts.
#[dialog_common::test]
async fn zz_d_a_write_of_memory_alone() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let mut wrong = Vec::new();
    for at in 1.. {
        let repo = test_repo(&session, &peer).await;
        let branch = repo.branch("main").open().perform(&session).await?;
        let stack = branch.stack().perform(&session).await?;
        stack.assert(says("0", "0")).perform(&session).await?;
        // Past the rules, so that the next write moves their mark.
        let fact = dialog_corpus::Fact {
            the: "page/other".parse()?,
            of: page(),
            is: Value::String("x".into()),
        };
        branch
            .commit(futures_util::stream::iter(vec![
                dialog_corpus::Instruction::Assert(fact, dialog_corpus::Cardinality::Many),
            ]))
            .perform(&session)
            .await?;
        let env = Interposing::new(session.clone());
        let other = stack.clone();
        env.under(Under::CellWrite, at, move |session| {
            Box::pin(async move {
                other
                    .assert(says("2", "2"))
                    .perform(session)
                    .await
                    .expect("lands");
            })
        });
        let mut changes = Changes::new();
        // It read the label "0", and notes it.
        let n = the!("page/note").of(page()).is("of label 0".to_string());
        n.cardinality(dialog_query::Cardinality::One)
            .at(session_layer())
            .assert(&mut changes);
        let done = stack.assert(changes).perform(&env).await;
        if !env.fired() {
            break;
        }
        let left = seen(&stack, &session).await?;
        wrong.push(format!("cell {at}: {:?} {left:?}", done.is_ok()));
    }
    panic!("{}", wrong.join("\n"));
}
