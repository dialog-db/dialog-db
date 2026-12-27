//! A poll of a live query answers as of one state, however many times it
//! evaluates its query (dialog-db/dialog-db#678). A poll that finds many
//! entities touched evaluates once for each; a write that lands between two
//! of them, into the primary, into a durable layer, into a memory layer or
//! into the branch's session overlay, is read by none and is the next
//! poll's to answer.
//!
//! Each page holds a body no row holds inline, read from the blob store
//! when its row is. With the caches emptied before the poll and one entity
//! evaluated at a time, the k-th body read is the k-th entity's, so a write
//! that lands under it lands after `k - 1` entities were evaluated and
//! before the rest: by order, on every run.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::iter::repeat_n;

use anyhow::Result;
use dialog_corpus::{Changes, Entity, Statement};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::query::Output as _;
use dialog_query::{Attribute, Concept, Query, the};

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{Interposing, Under, test_repo};
use crate::{
    Branch, Delta, HeldCaches, LayerDeclaration, LayerType, Stack, Subscription, session_layer,
};

/// A page's label (`page/label`): what the write before the poll changes,
/// so the poll finds every page touched.
#[derive(Attribute, Clone, PartialEq)]
#[domain("page")]
pub struct Label(pub String);

/// A page's body (`page/body`): longer than a row holds inline, and never
/// changed.
#[derive(Attribute, Clone, PartialEq)]
#[domain("page")]
pub struct Body(pub String);

/// A page's note (`page/note`): what the write under the poll changes.
#[derive(Attribute, Clone, PartialEq)]
#[domain("page")]
pub struct Note(pub String);

/// A page with a label, a body and a note.
#[derive(Concept, Debug, Clone, PartialEq)]
pub struct Page {
    /// The page.
    pub this: Entity,
    /// Its label.
    pub label: Label,
    /// Its body.
    pub body: Body,
    /// Its note.
    pub note: Note,
}

/// How many pages there are, each one evaluation of the poll.
const PAGES: u64 = 4;
/// Longer than the inline threshold (4096 bytes), so a body spills.
const BODY: usize = 6000;

/// Where the notes stand, and so what the write under the poll moves.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Place {
    /// The branch, polled through no stack.
    Branch,
    /// The session overlay of the branch, polled through no stack.
    Overlay,
    /// The stack's primary.
    Primary,
    /// A durable layer of the stack.
    Durable,
    /// A memory layer of the stack: its own.
    Memory,
}

impl Place {
    /// The layer a note is written `at`, for one that is not the
    /// primary's.
    fn layer(self) -> Option<Entity> {
        match self {
            Place::Durable => Some(durable()),
            Place::Memory => Some(session_layer()),
            Place::Branch | Place::Overlay | Place::Primary => None,
        }
    }
}

fn durable() -> Entity {
    "memory:notes".parse().expect("a layer")
}

fn page(index: u64) -> Entity {
    format!("page:{index}").parse().expect("an entity")
}

/// Every page's note as `text`, and no longer as `gone`.
fn notes(place: Place, text: &str, gone: Option<&str>) -> Changes {
    let mut changes = Changes::new();
    for index in 0..PAGES {
        let note = |text: &str| the!("page/note").of(page(index)).is(text.to_string());
        for (text, stands) in gone
            .into_iter()
            .map(|gone| (gone, false))
            .chain([(text, true)])
        {
            match (place.layer(), stands) {
                (Some(layer), true) => note(text).at(layer).assert(&mut changes),
                (Some(layer), false) => note(text).at(layer).retract(&mut changes),
                (None, true) => note(text).assert(&mut changes),
                (None, false) => note(text).retract(&mut changes),
            }
        }
    }
    changes
}

/// Write `changes` where the notes of `place` stand.
async fn write<S: PeerSpace>(
    place: Place,
    changes: Changes,
    (branch, stack): &(Branch, Stack),
    env: &Peer<S, Session>,
) -> Result<()> {
    match place {
        Place::Branch => {
            let transaction = branch.transaction().assert(changes);
            transaction.commit().publish().perform(env).await?;
        }
        Place::Overlay => {
            branch.overlay().apply(changes)?;
        }
        Place::Primary | Place::Durable | Place::Memory => {
            stack.assert(changes).perform(env).await?;
        }
    }
    Ok(())
}

/// Each row, with its label and its note.
fn said(rows: &[Page]) -> Vec<String> {
    let mut said: Vec<String> = rows
        .iter()
        .map(|row| format!("{} {} {}", row.this, row.label.0, row.note.0))
        .collect();
    said.sort();
    said
}

/// The rows of every page with `label` and `note`.
fn every(label: &str, note: &str) -> Vec<String> {
    (0..PAGES)
        .map(|index| format!("{} {label} {note}", page(index)))
        .collect()
}

/// `rows` with `delta` applied.
fn apply(rows: &mut Vec<Page>, delta: Option<Delta<Page>>) {
    let Some(delta) = delta else { return };
    rows.retain(|row| !delta.retracted.contains(row));
    rows.extend(delta.asserted);
}

/// A poll that finds every page touched, with the notes of `place`
/// rewritten under the `at`-th body it reads. Answers whether the poll
/// read so many.
async fn polled<S: PeerSpace>(
    place: Place,
    at: u64,
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<bool> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let mut pages = branch
        .transaction()
        .assert(LayerDeclaration::new(durable(), LayerType::Branch));
    for index in 0..PAGES {
        let mut body = repeat_n('b', BODY).collect::<String>();
        body.push_str(&format!("{} {index}", branch.of()));
        pages = pages
            .assert(Label::of(page(index)).is("old".to_string()))
            .assert(Body::of(page(index)).is(body));
    }
    pages.commit().publish().perform(session).await?;
    branch.refresh(session).await?;
    let stack = branch.stack().perform(session).await?;
    let lines = (branch, stack);
    write(place, notes(place, "before", None), &lines, session).await?;

    let query = Query::<Page>::default();
    let live: Subscription<Query<Page>> = match place {
        Place::Branch | Place::Overlay => lines.0.subscribe(query),
        Place::Primary | Place::Durable | Place::Memory => lines.1.subscription(query),
    };
    let mut live = live.with_window(1);
    let mut rows = Vec::new();
    apply(&mut rows, live.poll(session).await?);
    assert_eq!(said(&rows), every("old", "before"), "{place:?}");

    let mut labels = lines.0.transaction();
    for index in 0..PAGES {
        labels = labels
            .retract(Label::of(page(index)).is("old".to_string()))
            .assert(Label::of(page(index)).is("new".to_string()));
    }
    labels.commit().publish().perform(session).await?;
    HeldCaches::of(session).clear();

    let env = Interposing::new(session.clone());
    let under = lines.clone();
    env.under(Under::BlobLoad, at, move |session| {
        Box::pin(async move {
            let changes = notes(place, "after", Some("before"));
            write(place, changes, &under, session)
                .await
                .expect("the write under the poll lands");
        })
    });
    let evaluated = live.recomputes();
    apply(&mut rows, live.poll(&env).await?);
    assert_eq!(
        live.recomputes(),
        evaluated,
        "{place:?}: the poll evaluated each page on its own"
    );
    assert_eq!(
        said(&rows),
        every("new", "before"),
        "{place:?}: written under body {at}, and read by the poll under way"
    );
    let fired = env.fired();
    env.disarm();

    apply(&mut rows, live.poll(session).await?);
    let note = if fired { "after" } else { "before" };
    assert_eq!(said(&rows), every("new", note), "{place:?}: the next poll");
    let fresh: Vec<Page> = match place {
        Place::Branch | Place::Overlay => {
            let query = lines.0.query();
            let query = query.select(Query::<Page>::default());
            query.perform(session).try_vec().await?
        }
        Place::Primary | Place::Durable | Place::Memory => {
            let query = lines.1.query();
            let query = query.select(Query::<Page>::default());
            query.perform(session).try_vec().await?
        }
    };
    assert_eq!(said(&rows), said(&fresh), "{place:?}: a fresh read");
    Ok(fired)
}

/// Poll with the write under each body the poll reads: before the first
/// page is evaluated, between every two and in the last.
async fn sweep<S: PeerSpace>(
    place: Place,
    (session, peer): (Peer<S, Session>, Peer<S>),
) -> Result<()> {
    let mut met = 0;
    while polled(place, met + 1, &session, &peer).await? {
        met += 1;
    }
    assert_eq!(met, PAGES, "{place:?}: a body read for each page evaluated");
    Ok(())
}

#[dialog_common::test]
async fn a_poll_reads_one_head_of_its_branch() -> Result<()> {
    sweep(Place::Branch, test_session_with_peer().await).await
}

#[dialog_common::test]
async fn a_poll_reads_its_session_overlay_at_one_instant() -> Result<()> {
    sweep(Place::Overlay, test_session_with_peer().await).await
}

#[dialog_common::test]
async fn a_poll_through_a_stack_reads_one_head_of_its_primary() -> Result<()> {
    sweep(Place::Primary, test_session_with_peer().await).await
}

#[dialog_common::test]
async fn a_poll_through_a_stack_reads_a_durable_layer_where_its_head_points_it() -> Result<()> {
    sweep(Place::Durable, test_session_with_peer().await).await
}

#[dialog_common::test]
async fn a_poll_through_a_stack_reads_a_memory_layer_at_one_instant() -> Result<()> {
    sweep(Place::Memory, test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn a_poll_reads_one_state_of_every_layer_on_the_filesystem() -> Result<()> {
    for place in [Place::Branch, Place::Primary, Place::Durable] {
        let root = tempfile::tempdir()?;
        sweep(place, filesystem_session_with_peer(root.path()).await?).await?;
    }
    Ok(())
}
