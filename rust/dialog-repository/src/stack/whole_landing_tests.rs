//! A write into the branch and a memory layer shows in both at once: a poll
//! finds it in the branch and in the layer, or in neither
//! (dialog-db/dialog-db#1910).

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::sync::Arc;

use anyhow::Result;
use dialog_corpus::{Changes, Entity, Statement as _};
use dialog_peer::helpers::test_session_with_peer;
use dialog_query::{Attribute, Concept, InductiveRule, Query, the};
use parking_lot::Mutex;
use serde_json::json;

use crate::helpers::{Interposing, Under, test_repo};
use crate::{Delta, Subscription};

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

/// An effect that reads no layer: a commit on a branch alone that installs
/// it writes a note of it beside the branch's head.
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
/// note out of its session overlay and installs an effect. A poll runs
/// while the note of the effect is written, after the store took the head,
/// which the store in memory does at once: it finds the label written and
/// the page's note gone.
#[dialog_common::test]
async fn it_shows_the_overlay_as_the_head_moves() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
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
    let (under, met) = (branch.clone(), polled.clone());
    env.under(Under::CellWrite, 2, move |session| {
        Box::pin(async move {
            let moved = under.revision() != before;
            let delta = live.poll(session).await.expect("the poll reads");
            apply(&mut rows, delta);
            *met.lock() = Some((moved, said(&rows)));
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
    assert_eq!(
        polled.lock().take(),
        Some((true, Vec::new())),
        "the head has moved, and the note is gone with it"
    );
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

    use crate::session_layer;
    use tokio::runtime::{Builder, Runtime};

    const WRITES: usize = 500;

    fn numbered(at: usize) -> Changes {
        let mut changes = Changes::new();
        let label = |at: usize| the!("page/label").of(page()).is(at.to_string());
        let note = |at: usize| the!("page/note").of(page()).is(at.to_string());
        if let Some(last) = at.checked_sub(1) {
            label(last).retract(&mut changes);
            note(last).at(session_layer()).retract(&mut changes);
        }
        label(at).assert(&mut changes);
        note(at).at(session_layer()).assert(&mut changes);
        changes
    }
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
