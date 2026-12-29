//! A write into the branch and a memory layer shows in both at once: a poll
//! finds it in the branch and in the layer, or in neither
//! (dialog-db/dialog-db#1910).

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::future::pending;
use std::sync::Arc;

use anyhow::Result;
use dialog_corpus::{Cardinality, Changes, Entity, Fact, Instruction, Statement as _};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::query::Output as _;
use dialog_query::{
    Attribute, AttributeQuery, Concept, InductiveRule, Query, Relation, Term, Value, the,
};
use futures_util::future::{Either, select};
use futures_util::stream::iter;
use parking_lot::Mutex;
use serde_json::json;
use tokio::sync::Notify;

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{Failing, Interposing, Refusal, Under, test_repo};
use crate::{
    CommitError, Delta, Download, LayerDeclaration, LayerType, PublishError, Stack, Subscription,
    memory_layer, session_layer,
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
#[dialog_common::test]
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
#[dialog_common::test]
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

/// `label` in the branch and `note` in `session:`, each in the place of the
/// one before it.
fn says(label: &str, note: &str) -> Changes {
    let mut changes = Changes::new();
    the!("page/label")
        .of(page())
        .is(label.to_string())
        .cardinality(Cardinality::One)
        .assert(&mut changes);
    the!("page/note")
        .of(page())
        .is(note.to_string())
        .cardinality(Cardinality::One)
        .at(session_layer())
        .assert(&mut changes);
    changes
}

/// What a query opened now answers.
async fn seen<S: PeerSpace>(
    stack: &Stack,
    session: &Peer<S, Session>,
) -> Result<Vec<(String, String)>> {
    let mut rows = Vec::new();
    let mut live: Subscription<Query<Page>> = stack.subscription(Query::<Page>::default());
    apply(&mut rows, live.poll(session).await?);
    Ok(said(&rows))
}

/// How a write ends without its writer being told that it landed.
#[derive(Clone, Copy, Debug)]
enum Lost {
    /// Its future is dropped at a cell the store has not taken.
    Dropped,
    /// Its future is dropped at a cell the store has taken.
    Taken,
    /// The store fails at a cell.
    Failed,
}

/// Makes a write of `changes` that is lost at the cell numbered `at`, or
/// answers `false` where it puts no such cell and lands.
async fn lose<S: PeerSpace>(
    stack: &Stack,
    session: &Peer<S, Session>,
    changes: Changes,
    lost: Lost,
    at: u64,
) -> Result<bool> {
    let under = match lost {
        Lost::Failed => {
            let env = Failing::new(session.clone());
            env.refuse(Refusal::Cell, at);
            let written = stack.assert(changes).perform(&env).await;
            return match env.failed() {
                0 => written.map(|_| false).map_err(Into::into),
                _ => Ok(true),
            };
        }
        Lost::Dropped => Under::CellWrite,
        Lost::Taken => Under::CellTaken,
    };
    let env = Interposing::new(session.clone());
    let stopped = Arc::new(Notify::new());
    let stop = stopped.clone();
    env.under(under, at, move |_| {
        Box::pin(async move {
            stop.notify_one();
            pending::<()>().await;
        })
    });
    let write = Box::pin(stack.assert(changes).perform(&env));
    match select(write, Box::pin(stopped.notified())).await {
        Either::Left((written, _)) => {
            written?;
            Ok(false)
        }
        Either::Right(_) => Ok(true),
    }
}

/// A write is lost at each cell it puts, in turn, and made again with the
/// same facts for the branch and another note. The two make one revision, and
/// what is read is the one made again, also once the head is read again.
async fn keeps_a_write_made_again<S: PeerSpace>(
    (session, peer): (Peer<S, Session>, Peer<S>),
) -> Result<()> {
    let (mut left, mut wrong) = (0, Vec::new());
    for lost in [Lost::Dropped, Lost::Taken, Lost::Failed] {
        for at in 1.. {
            let repo = test_repo(&session, &peer).await;
            let branch = repo.branch("main").open().perform(&session).await?;
            let stack = branch.stack().perform(&session).await?;
            stack.assert(says("0", "0")).perform(&session).await?;
            if !lose(&stack, &session, says("1", "first"), lost, at).await? {
                assert!(at > 1, "a write puts a cell");
                break;
            }
            left += stack.primary().shown().waiting();
            stack.assert(says("1", "again")).perform(&session).await?;
            let then = seen(&stack, &session).await?;
            stack.primary().refresh(&session).await?;
            let after = seen(&stack, &session).await?;
            let again = [("1".to_string(), "again".to_string())];
            if then != again || after != again {
                wrong.push(format!(
                    "{lost:?} at cell {at}: {then:?}, read again {after:?}"
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    assert!(left > 0, "a write was left behind");
    Ok(())
}

#[dialog_common::test]
async fn it_keeps_a_write_made_again() -> Result<()> {
    keeps_a_write_made_again(test_session_with_peer().await).await
}

/// Native only: the web has no such provider, and
/// `it_keeps_a_write_made_again` covers it.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_keeps_a_write_made_again_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    keeps_a_write_made_again(filesystem_session_with_peer(root.path()).await?).await
}

/// How the head moves past a write that was left behind.
#[derive(Clone, Copy, Debug)]
enum Past {
    /// By the next write through the stack.
    Write,
    /// By a commit to the primary that runs no rules.
    Commit,
    /// By a pull of what another branch holds.
    Pull,
}

/// A write that is lost does not stay, with all it holds, once the head has
/// moved past it, whoever moves it, and the head is not read again for it.
#[dialog_common::test]
async fn it_lets_go_of_a_write_the_head_has_passed() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    for past in [Past::Write, Past::Commit, Past::Pull] {
        for lost in [Lost::Dropped, Lost::Failed] {
            let mut left = 0;
            for at in 1.. {
                let repo = test_repo(&session, &peer).await;
                let branch = repo.branch("main").open().perform(&session).await?;
                let stack = branch.stack().perform(&session).await?;
                stack.assert(says("0", "0")).perform(&session).await?;
                let other = repo.branch("other").open().perform(&session).await?;
                if matches!(past, Past::Pull) {
                    let write = other
                        .transaction()
                        .assert(Label::of(page()).is("2".to_string()));
                    write.commit().publish().perform(&session).await?;
                    branch.set_upstream(&other).perform(&session).await?;
                }
                if !lose(&stack, &session, says("1", "1"), lost, at).await? {
                    break;
                }
                left += branch.shown().waiting();
                match past {
                    Past::Write => {
                        stack.assert(says("2", "2")).perform(&session).await?;
                    }
                    Past::Commit => {
                        let fact = Fact {
                            the: "page/other".parse()?,
                            of: page(),
                            is: Value::String("2".into()),
                        };
                        let write = Instruction::Assert(fact, Cardinality::Many);
                        let commit = branch.commit(iter([write]));
                        commit.perform(&session).await?;
                    }
                    Past::Pull => {
                        let pull = branch.pull(Download::MinimalRanges);
                        pull.perform(&session).await?.expect("the head moves");
                    }
                }
                assert_eq!(branch.shown().waiting(), 0, "{past:?}, {lost:?} at {at}");
            }
            assert!(left > 0, "{past:?}, {lost:?}: a write was left behind");
        }
    }
    Ok(())
}
