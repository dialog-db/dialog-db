//! Two reads of what a primary declares, at two heads, end in either
//! order: the stack holds what the head the primary stands at declares,
//! whichever read began or ended last, and what the primary's session
//! store declares now (dialog-db/dialog-db#1088). Each test holds one
//! read of a head's tree back while the other runs. Run on the volatile
//! and the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::any::Any;
use std::future::Future;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use anyhow::Result;
use dialog_capability::{Command, Provider, Resume};
use dialog_common::{Blake3Hash, ConditionalSend, ConditionalSync, Held, Holds};
use dialog_corpus::tree::CorpusNode;
use dialog_corpus::{Entity, Statement as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::attribute::Relation;
use dialog_query::query::{Output as _, PremiseQuery, PremiseRow};
use dialog_query::{AttributeQuery, Premise, Proposition, Term, the};
use dialog_search_tree::nodes;
use futures_util::future::{Either, select};
use tokio::sync::Notify;

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::test_repo;
use crate::{Branch, LayerDeclaration, LayerType, Revision, Stack, erased};

/// An env that holds back every read of one tree node until it is let go.
#[derive(Clone)]
struct Holding<P> {
    inner: P,
    node: Blake3Hash,
    reached: Arc<Notify>,
    gone: Arc<AtomicBool>,
    going: Arc<Notify>,
}

impl<P> Holding<P> {
    /// `inner`, holding back the root of the tree of `head`.
    fn of(inner: P, head: &Revision) -> Self {
        Self {
            inner,
            node: Blake3Hash::from(*head.tree.hash()),
            reached: Arc::default(),
            gone: Arc::default(),
            going: Arc::default(),
        }
    }

    /// Run `reading` until it asks for the node.
    async fn reach(&self, reading: impl Future + Unpin) {
        match select(reading, pin!(self.reached.notified())).await {
            Either::Left(_) => panic!("the read ended without asking for the node"),
            Either::Right(_) => {}
        }
    }

    /// Answer the reads held back, and every one after.
    fn go(&self) {
        self.gone.store(true, Ordering::SeqCst);
        self.going.notify_waiters();
    }
}

impl<P: Holds> Holds for Holding<P> {
    fn held(&self, key: &str) -> Option<Held> {
        self.inner.held(key)
    }

    fn hold(&self, key: String, handle: Held) {
        self.inner.hold(key, handle)
    }

    fn held_or(&self, key: &str, make: &dyn Fn() -> Held) -> Held {
        self.inner.held_or(key, make)
    }
}

impl<C, P> Provider<C> for Holding<P>
where
    C: Command + 'static,
    C::Input: ConditionalSend + 'static,
    C::Output: ConditionalSend + 'static,
    P: Provider<C> + ConditionalSync,
{
    fn execute(&self, input: C::Input) -> Resume<'_, C::Output> {
        let held = !self.gone.load(Ordering::SeqCst)
            && (&input as &dyn Any)
                .downcast_ref::<nodes::Read<CorpusNode>>()
                .is_some_and(|read| read.name == self.node);
        if !held {
            return self.inner.execute(input);
        }
        Resume::later(async move {
            let going = self.going.notified();
            self.reached.notify_one();
            if !self.gone.load(Ordering::SeqCst) {
                going.await;
            }
            self.inner.execute(input).await
        })
    }
}

fn entity(text: &str) -> Entity {
    text.parse().expect("an entity")
}

fn declaration(layer: &str) -> LayerDeclaration {
    LayerDeclaration::new(entity(layer), LayerType::Branch)
}

/// A stack, and three heads of its primary the stack made none of: `one`,
/// declaring `memory:one`, which holds the tag `n`; `two`, declaring
/// `memory:two` in its place; and `three`, declaring `memory:three` in
/// that one's. The primary holds the tag `p` in each.
struct Raced<E> {
    env: E,
    branch: Branch,
    stack: Stack,
    one: Revision,
    two: Revision,
}

impl<S: PeerSpace> Raced<Peer<S, Session>> {
    /// A stack whose primary stands at `two`, and which last resolved
    /// before `one`.
    async fn of((session, peer): (Peer<S, Session>, Peer<S>)) -> Result<Self> {
        let repo = test_repo(&session, &peer).await;
        let branch = repo.branch("main").open().perform(&session).await?;
        branch
            .transaction()
            .assert(the!("doc/tag").of(entity("doc:1")).is("p".to_string()))
            .commit()
            .publish()
            .perform(&session)
            .await?;
        let stack = branch.stack().perform(&session).await?;
        let writer = branch.stack().perform(&session).await?;
        writer
            .assert(declaration("memory:one"))
            .perform(&session)
            .await?;
        writer
            .assert(
                the!("doc/tag")
                    .of(entity("doc:1"))
                    .is("n".to_string())
                    .at(entity("memory:one")),
            )
            .perform(&session)
            .await?;
        let one = branch.revision().expect("a head");
        let two = moved(&branch, &session, "memory:one", "memory:two").await?;
        Ok(Self {
            env: session,
            branch,
            stack,
            one,
            two,
        })
    }

    /// Resolve the stack's layers at `head`, as a reader pinned there
    /// does.
    async fn resolve(&self, head: &Revision) -> Result<()> {
        self.stack.resolve_at(Some(head), &self.env).await?;
        Ok(())
    }

    /// The durable layers the stack holds.
    fn held(&self) -> Vec<Entity> {
        self.stack.durables().layers().to_vec()
    }

    /// An env that holds back the read of `head`'s tree.
    fn holding(&self, head: &Revision) -> Holding<Peer<S, Session>> {
        Holding::of(self.env.clone(), head)
    }
}

/// `branch` declaring `to` in place of `from`, by a commit no stack makes.
async fn moved<S: PeerSpace>(
    branch: &Branch,
    env: &Peer<S, Session>,
    from: &str,
    to: &str,
) -> Result<Revision> {
    Ok(branch
        .transaction()
        .retract(declaration(from))
        .assert(declaration(to))
        .commit()
        .publish()
        .perform(env)
        .await?)
}

/// `doc/tag` of `doc:1` with its layer.
fn tags() -> Result<PremiseQuery> {
    let read = AttributeQuery::new(
        Term::from(Relation::from(
            "doc/tag".parse::<dialog_corpus::Relation>()?,
        )),
        Term::from(entity("doc:1")),
        Term::var("tag"),
        Term::blank(),
        Some(dialog_query::Cardinality::Many),
    )
    .with_layer(Term::var("layer"));
    Ok(PremiseQuery::new(
        vec![Premise::Assert(Proposition::Attribute(Box::new(read)))],
        ["tag", "layer"],
    )?)
}

fn spelled(rows: &[PremiseRow]) -> Vec<String> {
    let mut rows: Vec<String> = rows
        .iter()
        .map(|row| match (row.get("tag"), row.get("layer")) {
            (Some(Value::String(tag)), Some(Value::Entity(layer))) => format!("{tag}/{layer}"),
            other => format!("{other:?}"),
        })
        .collect();
    rows.sort();
    rows
}

/// A read at a head the primary has left ends after one at the head it
/// stands at: the stack keeps the later head's layers, builds nothing,
/// and answers the late reader at its own head.
async fn older_ends_last<S: PeerSpace>(peers: (Peer<S, Session>, Peer<S>)) -> Result<()> {
    let raced = Raced::of(peers).await?;
    let holding = raced.holding(&raced.one);
    {
        let mut late = pin!(raced.stack.resolve_at(Some(&raced.one), &holding));
        holding.reach(&mut late).await;
        raced.resolve(&raced.two).await?;
        let generation = raced.stack.generation();
        assert_eq!(raced.held(), vec![entity("memory:two")]);
        holding.go();
        let answered = late.await?;
        assert_eq!(answered.durables.layers(), [entity("memory:one")]);
        assert_eq!(raced.held(), vec![entity("memory:two")]);
        assert_eq!(raced.stack.generation(), generation);
    }

    // One that begins later, too.
    raced.resolve(&raced.one).await?;
    assert_eq!(raced.held(), vec![entity("memory:two")]);
    Ok(())
}

#[dialog_common::test]
async fn it_keeps_the_layers_of_the_later_head() -> Result<()> {
    older_ends_last(test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_keeps_the_layers_of_the_later_head_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    older_ends_last(filesystem_session_with_peer(root.path()).await?).await
}

/// A query pinned at a head reads the layers that head declares and
/// points, while the stack moves on to the next.
async fn query_at_its_head<S: PeerSpace>(peers: (Peer<S, Session>, Peer<S>)) -> Result<()> {
    let raced = Raced::of(peers).await?;
    // The primary stands at `one` when the query begins.
    raced
        .branch
        .reset(raced.one.clone())
        .perform_unchecked(&raced.env)
        .await?;
    let holding = raced.holding(&raced.one);
    let query = raced.stack.query();
    let mut late = Box::pin(async {
        let rows: Vec<PremiseRow> = query.select(tags()?).perform(&holding).try_vec().await?;
        anyhow::Ok(spelled(&rows))
    });
    holding.reach(&mut late).await;
    raced
        .branch
        .reset(raced.two.clone())
        .perform(&raced.env)
        .await?;
    raced.resolve(&raced.two).await?;
    holding.go();
    assert_eq!(late.await?, vec!["n/memory:one", "p/memory:"]);
    assert_eq!(raced.held(), vec![entity("memory:two")]);
    Ok(())
}

#[dialog_common::test]
async fn it_answers_a_query_at_the_head_it_pinned() -> Result<()> {
    query_at_its_head(test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_answers_a_query_at_the_head_it_pinned_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    query_at_its_head(filesystem_session_with_peer(root.path()).await?).await
}

/// A poll whose head the primary leaves while it resolves reads the next
/// one: its answer is what a query answers then, and the next poll has
/// nothing to add.
async fn poll_follows_the_head<S: PeerSpace>(peers: (Peer<S, Session>, Peer<S>)) -> Result<()> {
    let raced = Raced::of(peers).await?;
    raced
        .branch
        .reset(raced.one.clone())
        .perform_unchecked(&raced.env)
        .await?;
    let holding = raced.holding(&raced.one);
    let mut subscription = raced.stack.subscription(tags()?);
    let first = {
        let mut late = Box::pin(subscription.poll(&holding));
        holding.reach(&mut late).await;
        raced
            .branch
            .reset(raced.two.clone())
            .perform(&raced.env)
            .await?;
        raced.resolve(&raced.two).await?;
        holding.go();
        late.await?.expect("the first answer")
    };
    assert_eq!(spelled(&first.asserted), vec!["p/memory:"]);
    assert!(first.retracted.is_empty());
    assert!(subscription.poll(&raced.env).await?.is_none());
    Ok(())
}

#[dialog_common::test]
async fn it_polls_again_at_the_head_the_primary_moved_to() -> Result<()> {
    poll_follows_the_head(test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_polls_again_at_the_head_the_primary_moved_to_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    poll_follows_the_head(filesystem_session_with_peer(root.path()).await?).await
}

/// The session store and the tree are held apart: a read of the store
/// that ends first drops no read of a newer tree, and a read of a tree
/// that ends last brings back no older read of the store.
async fn store_and_tree<S: PeerSpace>(peers: (Peer<S, Session>, Peer<S>)) -> Result<()> {
    let raced = Raced::of(peers).await?;
    raced.resolve(&raced.two).await?;
    let three = moved(&raced.branch, &raced.env, "memory:two", "memory:three").await?;
    let holding = raced.holding(&three);
    let mut late = pin!(raced.stack.resolve_at(Some(&three), &holding));
    holding.reach(&mut late).await;
    // The store moves, and a reader pinned at `two` reads it alone.
    raced
        .branch
        .overlay()
        .assert(declaration("memory:overlaid"))?;
    raced.resolve(&raced.two).await?;
    let mut held = raced.held();
    held.sort();
    assert_eq!(held, vec![entity("memory:overlaid"), entity("memory:two")]);
    // It moves again, and nobody reads it before the tree is read.
    raced
        .branch
        .overlay()
        .retract(declaration("memory:overlaid"))?;
    raced.branch.overlay().assert(declaration("memory:last"))?;
    holding.go();
    assert!(late.await?.held);
    let mut held = raced.held();
    held.sort();
    assert_eq!(held, vec![entity("memory:last"), entity("memory:three")]);
    Ok(())
}

#[dialog_common::test]
async fn it_holds_the_session_store_and_the_tree_apart() -> Result<()> {
    store_and_tree(test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_holds_the_session_store_and_the_tree_apart_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    store_and_tree(filesystem_session_with_peer(root.path()).await?).await
}

/// A head moved backwards, as a release before dialog-db/dialog-db#682
/// moves one, is the head the primary stands at: its layers replace the
/// later edition's, and a read of the later edition that ends after them
/// does not bring those back.
async fn backwards<S: PeerSpace>(peers: (Peer<S, Session>, Peer<S>)) -> Result<()> {
    let raced = Raced::of(peers).await?;
    let holding = raced.holding(&raced.two);
    let mut late = pin!(raced.stack.resolve_at(Some(&raced.two), &holding));
    holding.reach(&mut late).await;
    raced
        .branch
        .reset(raced.one.clone())
        .perform_unchecked(&raced.env)
        .await?;
    raced.resolve(&raced.one).await?;
    assert_eq!(raced.held(), vec![entity("memory:one")]);
    holding.go();
    assert!(!late.await?.held);
    assert_eq!(raced.held(), vec![entity("memory:one")]);
    Ok(())
}

#[dialog_common::test]
async fn it_follows_a_head_moved_backwards() -> Result<()> {
    backwards(test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_follows_a_head_moved_backwards_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    backwards(filesystem_session_with_peer(root.path()).await?).await
}

/// A reader at the head the stack stands at, which finds the session
/// store alone moved, is overtaken before it can take the write lock by a
/// read at the head the primary has moved to: it is answered at its own
/// head, and the stack keeps the later head's layers. Between the locks
/// nothing awaits, so only another thread comes there; the layout lands
/// the other read itself, at the very place, on every platform.
async fn overtaken_between_locks<S: PeerSpace>(peers: (Peer<S, Session>, Peer<S>)) -> Result<()> {
    let raced = Raced::of(peers).await?;
    raced
        .branch
        .reset(raced.one.clone())
        .perform_unchecked(&raced.env)
        .await?;
    raced.resolve(&raced.one).await?;
    assert_eq!(raced.held(), vec![entity("memory:one")]);
    raced
        .branch
        .reset(raced.two.clone())
        .perform(&raced.env)
        .await?;
    raced
        .branch
        .overlay()
        .assert(declaration("memory:overlaid"))?;

    let layout = raced.stack.layout();
    layout
        .land_between_locks(&raced.two, erased(&raced.env))
        .await?;
    let answered = raced.stack.resolve_at(Some(&raced.one), &raced.env).await?;
    assert!(!layout.is_to_land(), "the other read landed in between");
    let mut layers = answered.durables.layers().to_vec();
    layers.sort();
    assert_eq!(layers, [entity("memory:one"), entity("memory:overlaid")]);
    assert!(!answered.held);
    let mut held = raced.held();
    held.sort();
    assert_eq!(held, [entity("memory:overlaid"), entity("memory:two")]);
    Ok(())
}

#[dialog_common::test]
async fn it_answers_a_reader_overtaken_between_its_locks() -> Result<()> {
    overtaken_between_locks(test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_answers_a_reader_overtaken_between_its_locks_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    overtaken_between_locks(filesystem_session_with_peer(root.path()).await?).await
}
