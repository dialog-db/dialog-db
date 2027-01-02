//! The answers of a store arrive in another order than it applied the
//! requests in: a cell holds what the store holds, whichever answer came
//! last (dialog-db/dialog-db#1387). [`Late`] applies each request when it
//! is made and holds its answer back until the test lets it go.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::any::Any;
use std::collections::BTreeMap;
use std::future::Future;
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::Result;
use dialog_capability::{Capability, Command, Provider, Resume, Subject};
use dialog_common::{ConditionalSend, ConditionalSync, Held, Holds};
use dialog_effects::memory;
use dialog_effects::memory::prelude::{
    CellScope, PublishExt as _, ResolveExt as _, RetractExt as _,
};
use dialog_storage::provider::Volatile;
use dialog_varsig::did;
use futures_util::future::{Either, poll_immediate, select};
use parking_lot::Mutex;
use tokio::sync::Notify;

use super::{Cache, Cell};
use crate::{PublishError, RetractError};

/// An env that holds back the answer of each request of a cell, once the
/// store has applied it.
pub(crate) struct Late<P> {
    inner: P,
    /// Told when the store applied a request and its answer waits.
    applied: Notify,
    /// The cell whose answers are held back.
    cell: String,
    made: AtomicU64,
    /// The publishes applied.
    publishes: AtomicU64,
    gates: Mutex<BTreeMap<u64, Arc<Notify>>>,
}

impl<P> Late<P> {
    pub(crate) fn of(inner: P, cell: &str) -> Self {
        Self {
            inner,
            applied: Notify::new(),
            cell: cell.to_string(),
            made: AtomicU64::default(),
            publishes: AtomicU64::default(),
            gates: Mutex::default(),
        }
    }

    /// The requests applied whose answer is held back, in the order they
    /// were made.
    pub(crate) fn waiting(&self) -> Vec<u64> {
        self.gates.lock().keys().copied().collect()
    }

    /// Run `writing`, a write to the cell made through this, until the
    /// store has applied a publish of it. What it reads of the cell before
    /// is answered at once.
    pub(crate) async fn published(&self, mut writing: impl Future + Unpin) {
        loop {
            match select(&mut writing, pin!(self.applied.notified())).await {
                Either::Left(_) => panic!("the write ended before its publish was applied"),
                Either::Right(_) if self.publishes.load(Ordering::SeqCst) > 0 => return,
                Either::Right(_) => {
                    for request in self.waiting() {
                        self.answer(request);
                    }
                }
            }
        }
    }

    /// Let go of the answer of `request`.
    pub(crate) fn answer(&self, request: u64) {
        let gate = self.gates.lock().remove(&request);
        gate.expect("the answer is held back").notify_one();
    }
}

impl<P: Holds> Holds for Late<P> {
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

impl<C, P> Provider<C> for Late<P>
where
    C: Command + 'static,
    C::Input: ConditionalSend + 'static,
    C::Output: ConditionalSend + 'static,
    P: Provider<C> + ConditionalSync,
{
    fn execute(&self, input: C::Input) -> Resume<'_, C::Output> {
        let publishes = (&input as &dyn Any).is::<Capability<memory::Publish>>();
        let of = {
            let input = &input as &dyn Any;
            let publish = input.downcast_ref::<Capability<memory::Publish>>();
            let resolve = input.downcast_ref::<Capability<memory::Resolve>>();
            let retract = input.downcast_ref::<Capability<memory::Retract>>();
            (publish.map(|request| request.cell().to_string()))
                .or(resolve.map(|request| request.cell().to_string()))
                .or(retract.map(|request| request.cell().to_string()))
        };
        if of.is_none_or(|cell| cell != self.cell) {
            return self.inner.execute(input);
        }
        Resume::later(async move {
            let request = self.made.fetch_add(1, Ordering::SeqCst);
            let output = self.inner.execute(input).await;
            if publishes {
                self.publishes.fetch_add(1, Ordering::SeqCst);
            }
            let gate = Arc::new(Notify::new());
            self.gates.lock().insert(request, gate.clone());
            self.applied.notify_one();
            gate.notified().await;
            output
        })
    }
}

fn cell() -> Cell<u64> {
    CellScope::new(Subject::from(did!("key:zAnswers")), "branch/test", "late").into()
}

type Running<'a, T> = Pin<Box<dyn Future<Output = T> + 'a>>;

/// Make the request of `running`, which the store applies; its answer
/// waits. The volatile store applies a request as it is polled.
async fn made<T>(running: &mut Running<'_, T>) {
    assert!(poll_immediate(running).await.is_none(), "answered already");
}

/// What the store holds in the cell.
async fn stored(env: &Late<Volatile>) -> Result<Option<u64>> {
    let other = cell();
    other.resolve().perform(&env.inner).await?;
    Ok(other.content())
}

/// The answer of a write arrives after that of the write built on it.
#[dialog_common::test]
async fn it_holds_the_later_write_whose_answer_came_first() -> Result<()> {
    let env = Late::of(Volatile::new(), "late");
    let cell = cell();
    let mut first: Running<_> = Box::pin(cell.checkpoint().publish(1, &env));
    made(&mut first).await;
    let mut read: Running<_> = Box::pin(cell.resolve().perform(&env));
    made(&mut read).await;
    env.answer(1);
    read.await?;
    assert_eq!(cell.content(), Some(1));
    let mut second: Running<_> = Box::pin(cell.checkpoint().publish(2, &env));
    made(&mut second).await;
    env.answer(2);
    second.await?;
    assert_eq!(cell.content(), Some(2));

    env.answer(0);
    first.await?;
    assert_eq!(stored(&env).await?, Some(2));
    assert_eq!(cell.content(), Some(2), "the later write stands");
    Ok(())
}

/// A read answers what a write replaced while its answer was under way.
#[dialog_common::test]
async fn it_holds_the_write_that_replaced_what_a_read_answers() -> Result<()> {
    let env = Late::of(Volatile::new(), "late");
    let cell = cell();
    let mut empty: Running<_> = Box::pin(cell.resolve().perform(&env));
    made(&mut empty).await;
    let mut write: Running<_> = Box::pin(cell.publish(1).perform(&env));
    made(&mut write).await;
    env.answer(1);
    write.await?;
    env.answer(0);
    empty.await?;
    assert_eq!(cell.content(), Some(1), "the cell is empty no more");

    let mut full: Running<_> = Box::pin(cell.resolve().perform(&env));
    made(&mut full).await;
    let mut retraction: Running<_> = Box::pin(cell.retract().perform(&env));
    made(&mut retraction).await;
    env.answer(3);
    retraction.await?;
    env.answer(2);
    full.await?;
    assert_eq!(cell.content(), None, "the retraction stands");
    Ok(())
}

/// A write through another handle, which this cell knows nothing of, is
/// read before the answer of the write it replaced arrives, or after.
#[dialog_common::test]
async fn it_holds_what_another_handle_wrote_over_its_write() -> Result<()> {
    for read_ends_first in [true, false] {
        let env = Late::of(Volatile::new(), "late");
        let cell = cell();
        let mut write: Running<_> = Box::pin(cell.publish(1).perform(&env));
        made(&mut write).await;
        let other = self::cell();
        other.resolve().perform(&env.inner).await?;
        other.publish(2).perform(&env.inner).await?;
        let mut read: Running<_> = Box::pin(cell.resolve().perform(&env));
        made(&mut read).await;
        if read_ends_first {
            env.answer(1);
            read.await?;
            env.answer(0);
            write.await?;
        } else {
            env.answer(0);
            write.await?;
            env.answer(1);
            read.await?;
        }
        assert_eq!(cell.content(), Some(2), "read first: {read_ends_first}");
    }
    Ok(())
}

/// A request given up on does not stand in the way of a later answer.
#[dialog_common::test]
async fn it_takes_answers_after_a_request_is_dropped() -> Result<()> {
    let env = Late::of(Volatile::new(), "late");
    let cell = cell();
    let mut dropped: Running<_> = Box::pin(cell.publish(1).perform(&env));
    made(&mut dropped).await;
    drop(dropped);
    assert_eq!(cell.content(), None);
    cell.resolve().perform(&env.inner).await?;
    cell.publish(2).perform(&env.inner).await?;
    cell.publish(3).perform(&env.inner).await?;
    assert_eq!(cell.content(), Some(3));
    Ok(())
}

/// Two handles of one cell tell a third place what they are answered. It
/// holds what the store does, whichever answer comes last, while each
/// handle holds what it was answered itself.
#[dialog_common::test]
async fn it_tells_the_newest_of_what_two_handles_are_answered() -> Result<()> {
    let env = Late::of(Volatile::new(), "late");
    let told = Arc::new(Cache::<u64>::default());
    let (one, two) = (cell().telling(&told), cell().telling(&told));
    let mut empty: Running<_> = Box::pin(two.resolve().perform(&env));
    made(&mut empty).await;
    let mut write: Running<_> = Box::pin(one.publish(1).perform(&env));
    made(&mut write).await;
    env.answer(1);
    write.await?;
    env.answer(0);
    empty.await?;
    assert_eq!((one.content(), two.content()), (Some(1), None));
    assert_eq!(told.content(), Some(1), "what the write put there stands");

    // A write the store refuses tells nothing, and a handle that is gone
    // leaves what it told.
    let refused = two.publish(2).perform(&env.inner).await;
    assert!(
        matches!(refused, Err(PublishError::VersionMismatch { .. })),
        "{refused:?}"
    );
    one.publish(3).perform(&env.inner).await?;
    drop(one);
    assert_eq!(told.content(), Some(3));
    two.resolve().perform(&env.inner).await?;
    two.retract().perform(&env.inner).await?;
    assert_eq!(told.content(), None);
    Ok(())
}

/// Twelve requests of one cell, made and answered in an order `seed`
/// gives, `emptied` by some of them or not: what the cell holds once each
/// is answered, and what the store holds. Each write puts a value of its
/// own, as those of a head do.
async fn generated(seed: u64, emptied: bool) -> Result<(Option<u64>, Option<u64>)> {
    let mut state = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
    let mut pick = |below: usize| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        (state % below as u64) as usize
    };
    let env = Late::of(Volatile::new(), "late");
    let cell = cell();
    let mut running: Vec<Running<Result<()>>> = Vec::new();
    for step in 0..12 {
        let request: Running<Result<()>> = match pick(if emptied { 5 } else { 4 }) {
            0 | 1 => Box::pin(async { Ok(cell.resolve().perform(&env).await?) }),
            2 | 3 => {
                let checkpoint = cell.checkpoint();
                let env = &env;
                Box::pin(async move {
                    match checkpoint.publish(step, env).await {
                        Ok(()) | Err(PublishError::VersionMismatch { .. }) => Ok(()),
                        Err(error) => Err(error.into()),
                    }
                })
            }
            _ => Box::pin(async {
                match cell.retract().perform(&env).await {
                    Ok(())
                    | Err(RetractError::Unobserved | RetractError::VersionMismatch { .. }) => {
                        Ok(())
                    }
                    Err(error) => Err(error.into()),
                }
            }),
        };
        running.push(request);
        let last = running.last_mut().expect("one was pushed");
        if let Some(done) = poll_immediate(last).await {
            done?;
            running.pop();
        }
        while pick(2) == 0 {
            let waiting = env.waiting();
            if waiting.is_empty() {
                break;
            }
            env.answer(waiting[pick(waiting.len())]);
            let mut still = Vec::new();
            for mut request in running {
                match poll_immediate(&mut request).await {
                    Some(done) => done?,
                    None => still.push(request),
                }
            }
            running = still;
        }
    }
    let mut waiting = env.waiting();
    while !waiting.is_empty() {
        env.answer(waiting.swap_remove(pick(waiting.len())));
        let mut still = Vec::new();
        for mut request in running {
            match poll_immediate(&mut request).await {
                Some(done) => done?,
                None => still.push(request),
            }
        }
        running = still;
    }
    assert!(running.is_empty(), "every request was answered");
    let (held, stored) = (cell.content(), stored(&env).await?);
    cell.resolve().perform(&env.inner).await?;
    assert_eq!(cell.content(), stored, "seed {seed}, resolved again");
    Ok((held, stored))
}

/// The cell holds what the store holds, in every order.
#[dialog_common::test]
async fn it_holds_what_the_store_holds_in_generated_orders() -> Result<()> {
    let mut landed = 0;
    for seed in 0..20_000 {
        let (held, stored) = generated(seed, false).await?;
        landed += usize::from(stored.is_some());
        assert_eq!(held, stored, "seed {seed}");
    }
    assert!(landed > 15_000, "most orders write a value: {landed}");
    Ok(())
}

/// Of a cell emptied and filled again meanwhile, an answer does not say
/// which time it was empty, so the cell can be left at an older state (see
/// `RequestOrder`), in few orders; and resolved again it holds what the store
/// holds, in every one.
#[dialog_common::test]
async fn it_holds_what_the_store_holds_in_most_orders_where_it_is_emptied() -> Result<()> {
    let mut behind = Vec::new();
    for seed in 0..20_000 {
        let (held, stored) = generated(seed, true).await?;
        if held != stored {
            behind.push(seed);
        }
    }
    assert!(behind.len() <= 5, "{} orders: {behind:?}", behind.len());
    Ok(())
}
