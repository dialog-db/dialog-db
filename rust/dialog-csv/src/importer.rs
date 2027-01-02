use dialog_corpus::{DialogCorpusError, Fact, InputError};
use futures_util::{Stream, StreamExt, TryFutureExt};
use std::pin::Pin;
use std::task::{Context, Poll, ready};
use tokio::io::AsyncRead;

use crate::place::{Mark, Placed};
use crate::row::{COLUMNS, CsvRow};

// bare-send-ok: dyn bound over a csv_async stream, which is Send on every target
type Rows = Pin<Box<dyn Stream<Item = Result<Fact, DialogCorpusError>> + Send>>;

/// Imports facts from CSV rows.
///
/// Expects columns: `the`, `of`, `as` (value type), `is`. Any other
/// column, such as the `cause` column earlier exports wrote, is ignored.
///
/// Implements [`Stream`] yielding one [`Fact`] per CSV row, or the error of a
/// row that is none.
///
/// A file that cannot be trusted as a whole ends the stream with
/// [`DialogCorpusError::Input`], after the rows before it: one whose heading
/// lacks a column, one that could not be read to its end, and one that ends
/// inside a row, whose last row is not given. So the last row needs a line
/// end, as every export writes it. An empty file is what an export of no
/// facts writes, and holds none. A file cut exactly between two rows cannot
/// be told from a whole one.
///
/// Readers are bounded on real `Send` (not `ConditionalSend`)
/// because `csv_async` requires it on every target.
pub struct CsvImporter {
    /// The rows still to come, or none once the file ended.
    rows: Option<Rows>,
    /// How far the file was read.
    mark: Mark,
    /// The row read last, not given until it is known to be whole.
    held: Option<Result<Fact, DialogCorpusError>>,
}

impl CsvImporter {
    /// Create a new CSV importer reading from the given reader.
    // bare-send-ok: csv_async bounds its readers on real Send on every target
    pub fn new<R: AsyncRead + Unpin + Send + 'static>(reader: R) -> Self {
        let reader = Placed::new(reader);
        let mark = reader.mark();
        let start = mark.clone();
        let mut deserializer = csv_async::AsyncReaderBuilder::new().create_deserializer(reader);
        let rows = async move {
            // A heading that does not read says nothing of any row.
            let heading = (deserializer.headers().await)
                .map_err(|error| InputError::Reader(error.to_string()))?;
            let lacking = COLUMNS
                .into_iter()
                .find(|column| !heading.iter().any(|named| named == *column));
            match lacking {
                Some(column) if !start.at_the_start() => {
                    Err(InputError::NoColumn { column }.into())
                }
                _ => Ok(deserializer
                    .into_deserialize::<CsvRow>()
                    .map(|row| row.map_err(refused).and_then(Fact::try_from))),
            }
        }
        .try_flatten_stream();
        Self {
            rows: Some(Box::pin(rows)),
            mark,
            held: None,
        }
    }
}

/// The error of a row, or of the file where reading it failed.
fn refused(error: csv_async::Error) -> DialogCorpusError {
    match error.is_io_error() {
        true => InputError::Reader(error.to_string()).into(),
        false => DialogCorpusError::Export(error.to_string()),
    }
}

// bare-send-ok: csv_async bounds its readers on real Send on every target
impl<R: AsyncRead + Unpin + Send + 'static> From<R> for CsvImporter {
    fn from(reader: R) -> Self {
        Self::new(reader)
    }
}

impl Stream for CsvImporter {
    type Item = Result<Fact, DialogCorpusError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        while let Some(rows) = &mut self.rows {
            match ready!(rows.as_mut().poll_next(cx)) {
                Some(Err(reason @ DialogCorpusError::Input(_))) => {
                    self.rows = None;
                    self.held = None;
                    return Poll::Ready(Some(Err(reason)));
                }
                Some(row) => {
                    if let Some(whole) = self.held.replace(row) {
                        return Poll::Ready(Some(whole));
                    }
                }
                None => {
                    self.rows = None;
                    if !self.mark.between_rows() {
                        self.held = None;
                        return Poll::Ready(Some(Err(InputError::Unfinished.into())));
                    }
                }
            }
        }
        Poll::Ready(self.held.take())
    }
}
