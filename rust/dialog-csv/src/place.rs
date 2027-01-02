//! Where in a CSV file its reader stands.
//!
//! A CSV reader takes the end of the input for the end of the last row, so a
//! file cut short gives a last row that says a part of what it said. What the
//! reader is given goes past here first, to tell the two apart.

use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};
use std::task::{Context, Poll, ready};

use tokio::io::{AsyncRead, ReadBuf, Result as IoResult};

/// A place in a CSV file, told as the reader of `csv_async` tells it: a quote
/// opens a field only as its first byte, and two inside a quoted field are
/// one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
enum Place {
    /// Before the first byte.
    Start,
    /// After a line end, or before the first byte of the first row.
    Row,
    /// Before the first byte of a field that is not the first of its row.
    Field,
    /// In a field with no quotes, or after what followed a closed quote.
    Bare,
    /// In a quoted field.
    Quoted,
    /// After a quote in a quoted field, which closes it or is the first of two.
    Quote,
}

impl Place {
    /// The place after `byte`.
    fn after(self, byte: u8) -> Self {
        match (self, byte) {
            (Self::Quoted, b'"') => Self::Quote,
            (Self::Quoted, _) | (Self::Quote, b'"') => Self::Quoted,
            (_, b'\n' | b'\r') => Self::Row,
            (_, b',') => Self::Field,
            (Self::Start | Self::Row | Self::Field, b'"') => Self::Quoted,
            _ => Self::Bare,
        }
    }
}

/// The place a [`Placed`] reader has come to.
#[derive(Clone, Debug)]
pub(crate) struct Mark(Arc<AtomicU8>);

impl Mark {
    fn is(&self, place: Place) -> bool {
        self.0.load(Ordering::Acquire) == place as u8
    }

    /// Whether nothing was read.
    pub(crate) fn at_the_start(&self) -> bool {
        self.is(Place::Start)
    }

    /// Whether what was read ends with a whole row, or holds nothing.
    pub(crate) fn between_rows(&self) -> bool {
        self.is(Place::Row) || self.at_the_start()
    }
}

/// A reader that keeps its [`Mark`] at what was read of it.
pub(crate) struct Placed<R> {
    reader: R,
    place: Place,
    mark: Mark,
}

impl<R> Placed<R> {
    pub(crate) fn new(reader: R) -> Self {
        let place = Place::Start;
        Self {
            reader,
            place,
            mark: Mark(Arc::new(AtomicU8::new(place as u8))),
        }
    }

    pub(crate) fn mark(&self) -> Mark {
        self.mark.clone()
    }
}

impl<R: AsyncRead + Unpin> AsyncRead for Placed<R> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<IoResult<()>> {
        let held = buf.filled().len();
        ready!(Pin::new(&mut self.reader).poll_read(cx, buf))?;
        let read = &buf.filled()[held..];
        self.place = read
            .iter()
            .fold(self.place, |place, byte| place.after(*byte));
        self.mark.0.store(self.place as u8, Ordering::Release);
        Poll::Ready(Ok(()))
    }
}
