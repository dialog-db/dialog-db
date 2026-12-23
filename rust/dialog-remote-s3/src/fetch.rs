//! A GET whose whole answer is wanted, body included.
//!
//! In a browser, a response whose headers arrived holds its connection
//! until its body is read: the browser buffers about two megabytes of it
//! and then stops taking bytes. Over HTTP/1.1 a browser opens six
//! connections per host, so six such responses that nobody reads stop
//! every other request to that host, for as long as they are left. A
//! reader leaves them so whenever it asks for several objects ahead and
//! then waits for another one: a scan over large values does between two
//! of its rows.
//!
//! So in a browser a request does not depend on its reader to go on: a task
//! of its own runs it, reads the body into memory, which frees the
//! connection, and leaves the answer for the reader. A reader that is
//! dropped aborts the task, and the request with it.
//!
//! What the tasks may take into memory for readers that have not come back is
//! bounded, by `UNREAD_BUDGET`. The body of an answer that does not fit is
//! left in the browser until its reader polls. Up to `BUFFERED` bytes the
//! browser holds it whole, and longer ones may keep `MAY_PAUSE` of the
//! host's connections. Only an answer past all of these is given up, which
//! frees its connection, and asked for again when its reader polls. A host
//! that speaks HTTP/2 has no such limit, but a page cannot tell one: the
//! protocol of a cross-origin response is hidden from it.
//!
//! Elsewhere the reader drives the request. A native client opens the
//! connections it needs, so an unread response blocks no other request.

use bytes::Bytes;
use reqwest::StatusCode;

use crate::S3Error;
use crate::s3::Permit;

/// The status and the whole body `permit` answers with.
#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
pub(crate) async fn fetch(permit: Permit) -> Result<(StatusCode, Bytes), S3Error> {
    let response = permit.send().await?;
    Ok((response.status(), response.bytes().await?))
}

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
pub(crate) use browser::fetch;

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
mod browser {
    use std::cell::{Cell, RefCell};
    use std::collections::HashMap;
    use std::future::poll_fn;
    use std::rc::Rc;
    use std::task::{Poll, Waker};
    use std::time::Duration;

    use dialog_common::time::sleep;
    use futures_util::future::{AbortHandle, Abortable, Either, select};

    use super::{Bytes, Permit, S3Error, StatusCode};

    /// How many bytes of bodies are taken into memory before their readers
    /// come back for them, over all requests of the thread.
    pub(super) const UNREAD_BUDGET: u64 = 16 * 1024 * 1024;

    /// The longest body a browser takes whole while nobody reads it, so that
    /// it holds no connection. Chromium was measured to take 2.0 MB and not
    /// 2.5 MB.
    const BUFFERED: u64 = 2_000_000;

    /// How many longer bodies may wait for their readers at one host, each
    /// holding a connection: one less than a browser opens over HTTP/1.1.
    const MAY_PAUSE: usize = 5;

    thread_local! {
        /// The bytes of bodies read, or being read, and not yet taken.
        static UNREAD: Cell<u64> = const { Cell::new(0) };
        /// How many bodies wait at each host, holding a connection.
        static PAUSED: RefCell<HashMap<String, usize>> = RefCell::default();
    }

    /// A body's share of [`UNREAD_BUDGET`], given back on drop.
    struct Unread(u64);

    impl Unread {
        /// Counts `bytes`, whether or not they fit.
        fn count(bytes: u64) -> Self {
            UNREAD.set(UNREAD.get().saturating_add(bytes));
            Self(bytes)
        }

        /// Counts `bytes` if they fit in the budget.
        fn fit(bytes: u64) -> Option<Self> {
            (UNREAD.get().saturating_add(bytes) <= UNREAD_BUDGET).then(|| Self::count(bytes))
        }
    }

    impl Drop for Unread {
        fn drop(&mut self) {
            UNREAD.set(UNREAD.get().saturating_sub(self.0));
        }
    }

    /// A body left in the browser until its reader comes.
    struct Paused {
        /// The host whose connection it holds, if it holds one.
        host: Option<String>,
    }

    impl Paused {
        /// A pause for a body of `length` from `host`, unless as many as may
        /// wait there already do.
        fn at(host: &str, length: Option<u64>) -> Option<Self> {
            if length.is_some_and(|length| length <= BUFFERED) {
                return Some(Self { host: None });
            }
            PAUSED.with_borrow_mut(|paused| {
                let waiting = paused.entry(host.to_string()).or_default();
                (*waiting < MAY_PAUSE).then(|| {
                    *waiting += 1;
                    Self {
                        host: Some(host.to_string()),
                    }
                })
            })
        }
    }

    impl Drop for Paused {
        fn drop(&mut self) {
            let Some(host) = &self.host else { return };
            PAUSED.with_borrow_mut(|paused| {
                if let Some(waiting) = paused.get_mut(host) {
                    *waiting -= 1;
                    if *waiting == 0 {
                        paused.remove(host);
                    }
                }
            });
        }
    }

    type Answer = Result<(StatusCode, Bytes, Unread), S3Error>;

    /// What a request's task and its reader leave for one another.
    #[derive(Default)]
    struct Desk {
        answer: RefCell<Option<Answer>>,
        /// Whether the reader polled since the task last asked.
        came: Cell<bool>,
        reader: RefCell<Option<Waker>>,
        task: RefCell<Option<Waker>>,
    }

    impl Desk {
        /// Leaves `answer` for the reader.
        fn leave(&self, answer: Answer) {
            self.answer.replace(Some(answer));
            wake(&self.reader);
        }

        /// Takes the answer, once it is there. This is the reader's side.
        async fn take(&self) -> Answer {
            poll_fn(|context| {
                if let Some(answer) = self.answer.take() {
                    return Poll::Ready(answer);
                }
                self.reader.replace(Some(context.waker().clone()));
                self.came.set(true);
                wake(&self.task);
                Poll::Pending
            })
            .await
        }

        /// Wakes the reader and waits until it polls. This is the task's
        /// side.
        async fn reader(&self) {
            self.came.set(false);
            wake(&self.reader);
            poll_fn(|context| {
                if self.came.get() {
                    return Poll::Ready(());
                }
                self.task.replace(Some(context.waker().clone()));
                Poll::Pending
            })
            .await;
        }
    }

    /// Wakes the waker in `slot`, if there is one, with the slot free again.
    fn wake(slot: &RefCell<Option<Waker>>) {
        let waker = slot.take();
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    /// Aborts a request's task on drop.
    struct Abort(AbortHandle);

    impl Drop for Abort {
        fn drop(&mut self) {
            self.0.abort();
        }
    }

    /// The status and the whole body `permit` answers with.
    pub(crate) async fn fetch(permit: Permit) -> Result<(StatusCode, Bytes), S3Error> {
        let desk = Rc::new(Desk::default());
        let (abort, registration) = AbortHandle::new_pair();
        let task = {
            let desk = desk.clone();
            async move {
                let answer = request(permit, &desk).await;
                desk.leave(answer);
            }
        };
        wasm_bindgen_futures::spawn_local(async move {
            // An aborted task has no reader left to tell.
            let _ = Abortable::new(task, registration).await;
        });
        let _abort = Abort(abort);
        let (status, body, _unread) = desk.take().await?;
        Ok((status, body))
    }

    async fn request(permit: Permit, desk: &Desk) -> Answer {
        let host = permit.url.origin().ascii_serialization();
        loop {
            let response = permit.clone().send().await?;
            let status = response.status();
            // An answer that does not say how long it is may be any length.
            let length = response.content_length();
            let unread = match length.and_then(Unread::fit) {
                Some(unread) => unread,
                None => {
                    let reader = std::pin::pin!(desk.reader());
                    if let Some(_paused) = Paused::at(&host, length) {
                        reader.await;
                    } else {
                        // A reader that is waiting polls before a timer
                        // fires, and then the body is its to have.
                        let turn = std::pin::pin!(sleep(Duration::ZERO));
                        if let Either::Right(_) = select(reader, turn).await {
                            drop(response);
                            desk.reader().await;
                            continue;
                        }
                    }
                    Unread::count(length.unwrap_or(0))
                }
            };
            let body = response.bytes().await?;
            return Ok((status, body, unread));
        }
    }

    #[cfg(all(test, feature = "helpers", dialog_test_wasm_integration))]
    pub(super) fn unread() -> u64 {
        UNREAD.get()
    }
}

// The tests are given a server, so a plain wasm build of them has none to run.
#[cfg(all(
    test,
    feature = "helpers",
    any(not(target_arch = "wasm32"), dialog_test_wasm_integration)
))]
mod tests;
