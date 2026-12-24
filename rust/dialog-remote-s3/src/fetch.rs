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
//! An object is asked for once: an answer that came is taken, whoever waits
//! for it. What is bounded is what is asked for ahead. While
//! `UNREAD_BUDGET` bytes lie unread, or `ASKED_AHEAD` requests have no
//! answer yet, a request is sent only once its reader is there and waits.
//! So what is held for readers that are away is at most what they asked for
//! while they waited, and the budget and `ASKED_AHEAD` objects more. The
//! first part has no limit here: a reader that waits is let through, and so
//! is each read asked for beside it, and all of them may then be left. Both
//! are counted for each thread. A reader is not there when its request
//! is polled in its place, as the scheduler of a peer does
//! ([`dialog_common::is_driven_for_another`]): the task needs no such help,
//! and an answer taken so would lie unread and uncounted.
//!
//! A request held back is sent with the permit it was given, which may have
//! run out by the time its reader comes.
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
    use std::future::poll_fn;
    use std::pin::pin;
    use std::rc::Rc;
    use std::task::{Poll, Waker};

    use dialog_common::is_driven_for_another;
    use futures_util::future::{AbortHandle, Abortable, select};

    use super::{Bytes, Permit, S3Error, StatusCode};

    /// How many bytes of bodies may lie unread before a request waits for
    /// its reader, over all requests of the thread.
    pub(super) const UNREAD_BUDGET: u64 = 16 * 1024 * 1024;

    /// How many requests may be without an answer before another waits for
    /// its reader: as many as a scan asks for ahead.
    pub(super) const ASKED_AHEAD: usize = 16;

    thread_local! {
        /// The bytes of bodies read, or being read, and not yet taken.
        static UNREAD: Cell<u64> = const { Cell::new(0) };
        /// The requests sent and not yet answered.
        static ASKED: Cell<usize> = const { Cell::new(0) };
        /// The tasks that wait for room to send their request.
        static WAITING: RefCell<Vec<Waker>> = const { RefCell::new(Vec::new()) };
    }

    /// Whether a request may be sent for a reader that is away.
    fn is_room() -> bool {
        UNREAD.get() < UNREAD_BUDGET && ASKED.get() < ASKED_AHEAD
    }

    /// Waits until [`is_room`].
    async fn room() {
        poll_fn(|context| {
            if is_room() {
                return Poll::Ready(());
            }
            WAITING.with_borrow_mut(|waiting| {
                let waker = context.waker();
                if !waiting.iter().any(|waits| waits.will_wake(waker)) {
                    waiting.push(waker.clone());
                }
            });
            Poll::Pending
        })
        .await;
    }

    /// Has the tasks that wait for room look again.
    fn make_room() {
        if is_room() {
            for waker in WAITING.take() {
                waker.wake();
            }
        }
    }

    /// The bytes of one body that lies unread, until dropped.
    struct Unread(u64);

    impl Unread {
        fn count(bytes: u64) -> Self {
            UNREAD.set(UNREAD.get().saturating_add(bytes));
            Self(bytes)
        }
    }

    impl Drop for Unread {
        fn drop(&mut self) {
            UNREAD.set(UNREAD.get().saturating_sub(self.0));
            make_room();
        }
    }

    /// A request sent and not yet answered, until dropped.
    struct Asked;

    impl Asked {
        fn count() -> Self {
            ASKED.set(ASKED.get() + 1);
            Self
        }
    }

    impl Drop for Asked {
        fn drop(&mut self) {
            ASKED.set(ASKED.get().saturating_sub(1));
            make_room();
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
                let is_reader = !is_driven_for_another();
                if is_reader && let Some(answer) = self.answer.take() {
                    return Poll::Ready(answer);
                }
                self.reader.replace(Some(context.waker().clone()));
                if is_reader {
                    self.came.set(true);
                    wake(&self.task);
                }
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

        /// Waits until the reader is there and stays: one that looks in and
        /// leaves again polls once, and one that waits polls when woken.
        async fn waits(&self) {
            self.reader().await;
            self.reader().await;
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
        if !is_room() {
            select(pin!(room()), pin!(desk.waits())).await;
        }
        let asked = Asked::count();
        let response = permit.send().await?;
        let status = response.status();
        let length = response.content_length();
        // Counted before the request is not, so that no other is let through
        // between the two.
        let mut unread = Unread::count(length.unwrap_or(0));
        drop(asked);
        let body = response.bytes().await?;
        if length.is_none() {
            unread = Unread::count(body.len() as u64);
        }
        Ok((status, body, unread))
    }

    #[cfg(all(test, feature = "helpers", dialog_test_wasm_integration))]
    pub(super) fn unread() -> u64 {
        UNREAD.get()
    }

    /// The bytes that lie unread, and the requests without an answer.
    #[cfg(all(test, feature = "helpers", dialog_test_wasm_integration))]
    pub(super) fn counted() -> (u64, usize) {
        (UNREAD.get(), ASKED.get())
    }
}

// The tests are given a server, so a plain wasm build of them has none to run.
#[cfg(all(
    test,
    feature = "helpers",
    any(not(target_arch = "wasm32"), dialog_test_wasm_integration)
))]
mod tests;
