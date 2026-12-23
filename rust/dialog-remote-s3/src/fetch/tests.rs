//! Reads whose readers do not come back for a while, over HTTP/1.1. In a
//! browser each of these stopped every other read before a request went on
//! without its reader; natively they pin that nothing changed.

use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use dialog_capability::{Provider, Subject, did};
use dialog_common::time::sleep;
use dialog_common::{Buffer, ConditionalSend, Held, Holds};
use dialog_corpus::helpers::CountingBlocks;
use dialog_corpus::tree::{Corpus, CorpusExt as _, spill_cache};
use dialog_corpus::{ArchiveDelta, Cardinality, Fact, Instruction, Selector, Value};
use dialog_effects::archive::{self, ArchiveError, Get};
use dialog_effects::blob::{self, Read};
use dialog_effects::prelude::*;
use dialog_search_tree::helpers::test_subject;
use futures_util::future::{Either, join, join_all, select};
use futures_util::{FutureExt as _, StreamExt as _, stream};

use crate::helpers::{LATE, Seen, SlowObjectsAddress};
use crate::s3::{Permit, S3, S3Invocation};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// More than a browser buffers of a response nobody reads, and little enough
/// that one more than [`CONNECTIONS`] fit in the budget for unread bodies,
/// so that no order of arrival has one asked for again.
const LARGE: usize = 2_390_000;

/// How many connections a browser opens to one host over HTTP/1.1.
const CONNECTIONS: usize = 6;

/// A client of the server at `address`.
#[derive(Clone)]
struct Client {
    url: String,
    site: S3,
}

impl Client {
    fn new(address: &SlowObjectsAddress) -> Self {
        Self {
            url: address.url.clone(),
            site: S3::default(),
        }
    }

    fn permit(&self, path: &str) -> Permit {
        Permit {
            url: format!("{}/{path}", self.url).parse().expect("a url"),
            method: "GET".into(),
            headers: vec![],
        }
    }

    /// The length of the object `name` of `size` bytes, read as a block.
    async fn block(&self, size: usize, name: String) -> anyhow::Result<usize> {
        let capability = Subject::from(did!("key:zSlowObjects"))
            .reader()
            .archive()
            .catalog("index")
            .get([4u8; 32]);
        let permit = self.permit(&format!("{size}/{name}"));
        let invocation = S3Invocation::<Get>::new(permit, capability);
        let block = Provider::<S3Invocation<Get>>::execute(&self.site, invocation).await?;
        Ok(block.map_or(0, |block| block.len()))
    }

    /// The same, read as a blob.
    async fn blob(&self, size: usize, name: String) -> anyhow::Result<usize> {
        let capability = Subject::from(did!("key:zSlowObjects"))
            .reader()
            .archive()
            .blob()
            .read([4u8; 32]);
        let permit = self.permit(&format!("{size}/{name}"));
        let invocation = S3Invocation::<Read>::new(permit, capability);
        let mut reader = Provider::<S3Invocation<Read>>::execute(&self.site, invocation).await?;
        let mut length = 0;
        while let Some(chunk) = reader.next().await? {
            length += chunk.len();
        }
        Ok(length)
    }

    async fn seen(&self) -> anyhow::Result<Seen> {
        let body = self.permit("seen").send().await?.bytes().await?;
        Ok(serde_json::from_slice(&body)?)
    }
}

/// `work`'s outcome, or a failure when it takes ten seconds.
async fn in_time<T>(work: impl Future<Output = anyhow::Result<T>>) -> anyhow::Result<T> {
    let (work, timeout) = (
        std::pin::pin!(work),
        std::pin::pin!(sleep(Duration::from_secs(10))),
    );
    match select(work, timeout).await {
        Either::Left((outcome, _)) => outcome,
        Either::Right(_) => anyhow::bail!("the read never answered"),
    }
}

/// Polls each of `reads` once, and gives the server time to answer them.
async fn leave<F: Future>(reads: &mut [Pin<Box<F>>]) {
    for read in reads {
        assert!(
            read.as_mut().now_or_never().is_none(),
            "nothing answered yet"
        );
    }
    sleep(LATE).await;
}

/// Blocks asked for and left take no connection from another read, and are
/// there, asked for once, when their readers come back.
#[dialog_common::test]
async fn it_reads_past_blocks_left_unread(address: SlowObjectsAddress) -> anyhow::Result<()> {
    let client = Client::new(&address);
    let mut left: Vec<_> = (0..CONNECTIONS)
        .map(|at| Box::pin(client.block(LARGE, format!("left-{at}"))))
        .collect();
    leave(&mut left).await;

    assert_eq!(in_time(client.block(LARGE, "next".into())).await?, LARGE);
    for read in join_all(left).await {
        assert_eq!(read?, LARGE);
    }
    assert_eq!(client.seen().await?.asked, CONNECTIONS + 1);
    Ok(())
}

/// Blobs are read by the same rule as blocks.
#[dialog_common::test]
async fn it_reads_past_blobs_left_unread(address: SlowObjectsAddress) -> anyhow::Result<()> {
    let client = Client::new(&address);
    let mut left: Vec<_> = (0..CONNECTIONS)
        .map(|at| Box::pin(client.blob(LARGE, format!("left-{at}"))))
        .collect();
    leave(&mut left).await;

    assert_eq!(in_time(client.blob(LARGE, "next".into())).await?, LARGE);
    for read in join_all(left).await {
        assert_eq!(read?, LARGE);
    }
    assert_eq!(client.seen().await?.asked, CONNECTIONS + 1);
    Ok(())
}

/// A read that is dropped ends its request, though its site lives on.
#[dialog_common::test]
async fn it_aborts_a_read_that_is_dropped(address: SlowObjectsAddress) -> anyhow::Result<()> {
    let client = Client::new(&address);
    let block = client.block(LARGE, "late-block".into());
    let blob = client.blob(LARGE, "late-blob".into());
    // Long enough to be asked for, and too short to be answered.
    let reads = Box::pin(join(block, blob));
    let dropped = select(reads, Box::pin(sleep(LATE / 2))).await;
    assert!(matches!(dropped, Either::Right(_)), "nothing answered yet");
    drop(dropped);
    sleep(LATE * 2).await;

    let expected = Seen {
        asked: 2,
        sent: 0,
        cut: 2,
    };
    assert_eq!(client.seen().await?, expected);
    Ok(())
}

/// Readers that wait for their objects ask for each once, however large
/// they are together.
#[dialog_common::test]
async fn it_asks_once_for_what_is_waited_for(address: SlowObjectsAddress) -> anyhow::Result<()> {
    let client = Client::new(&address);
    let reads = (0..12).map(|at| client.block(LARGE, format!("waited-{at}")));
    for read in join_all(reads).await {
        assert_eq!(read?, LARGE);
    }
    assert_eq!(client.seen().await?.asked, 12);
    Ok(())
}

/// What is held for readers that do not come back is bounded, and what did
/// not fit is there for them all the same.
#[dialog_common::test]
async fn it_bounds_what_it_holds_unread(address: SlowObjectsAddress) -> anyhow::Result<()> {
    let client = Client::new(&address);
    let mut left: Vec<_> = (0..16)
        .map(|at| Box::pin(client.block(LARGE, format!("left-{at}"))))
        .collect();
    leave(&mut left).await;
    sleep(LATE * 2).await;

    #[cfg(target_arch = "wasm32")]
    {
        let held = super::browser::unread();
        assert!(held >= LARGE as u64, "{held} bytes held");
        assert!(held <= super::browser::UNREAD_BUDGET, "{held} bytes held");
    }
    assert_eq!(in_time(client.block(LARGE, "next".into())).await?, LARGE);
    let left = in_time(async { Ok(join_all(left).await) }).await?;
    for read in left {
        assert_eq!(read?, LARGE);
    }
    // Seven fit and five wait in the browser; four were given up.
    #[cfg(target_arch = "wasm32")]
    {
        assert_eq!(super::browser::unread(), 0, "every share is given back");
        assert_eq!(client.seen().await?.asked, 16 + 1 + 4);
    }
    #[cfg(not(target_arch = "wasm32"))]
    assert_eq!(client.seen().await?.asked, 16 + 1);
    Ok(())
}

/// What does not fit is asked for once all the same, while it leaves a
/// connection to the others: fewer large objects than there are
/// connections, and any number the browser holds whole.
#[dialog_common::test]
async fn it_asks_once_for_what_can_wait(address: SlowObjectsAddress) -> anyhow::Result<()> {
    for (size, count) in [(5_000_000, CONNECTIONS - 1), (1_900_000, 20)] {
        let client = Client::new(&address);
        let before = client.seen().await?.asked;
        let mut left: Vec<_> = (0..count)
            .map(|at| Box::pin(client.block(size, format!("left-{at}"))))
            .collect();
        leave(&mut left).await;
        sleep(LATE).await;

        assert_eq!(in_time(client.block(size, "next".into())).await?, size);
        for read in in_time(async { Ok(join_all(left).await) }).await? {
            assert_eq!(read?, size);
        }
        assert_eq!(client.seen().await?.asked - before, count + 1);
    }
    Ok(())
}

/// Blocks whose large values come from a server, as a blob each: the first
/// asked for at once, the others late.
#[derive(Clone)]
struct RemoteValues {
    blocks: CountingBlocks,
    client: Client,
    asked: Arc<AtomicUsize>,
}

impl Holds for RemoteValues {
    fn held(&self, _key: &str) -> Option<Held> {
        None
    }

    fn hold(&self, _key: String, _handle: Held) {}
}

#[dialog_capability::provider]
impl Provider<archive::Load> for RemoteValues {
    async fn execute(&self, load: archive::Load) -> Result<Option<Buffer>, ArchiveError> {
        Provider::<archive::Load>::execute(&self.blocks, load).await
    }
}

dialog_search_tree::reads_nodes_through_blocks!(RemoteValues);

#[dialog_capability::provider]
impl Provider<blob::Load> for RemoteValues {
    async fn execute(&self, load: blob::Load) -> Result<Option<Buffer>, ArchiveError> {
        let at = self.asked.fetch_add(1, Ordering::SeqCst);
        let name = if at == 0 {
            "first".into()
        } else {
            format!("late-{at}")
        };
        self.client
            .blob(LARGE, name)
            .await
            .map_err(|error| ArchiveError::Storage(error.to_string()))?;
        Provider::<blob::Load>::execute(&self.blocks, load).await
    }
}

/// Takes one row of `rows`, reads something else, then takes the rest.
async fn read_between_rows<Row, Error: std::error::Error + Send + Sync + 'static>(
    client: &Client,
    values: usize,
    rows: impl futures_util::Stream<Item = Result<Row, Error>> + ConditionalSend,
) -> anyhow::Result<()> {
    let mut rows = Box::pin(rows);
    assert!(rows.next().await.transpose()?.is_some());
    assert_eq!(in_time(client.blob(LARGE, "between".into())).await?, LARGE);
    let mut taken = 1;
    while let Some(row) = in_time(async { Ok(rows.next().await) }).await? {
        row?;
        taken += 1;
    }
    assert_eq!(taken, values);
    assert_eq!(client.seen().await?.asked, values + 1);
    Ok(())
}

/// A corpus of `values` large values, one an entity.
async fn large_values(blocks: &CountingBlocks, values: usize) -> anyhow::Result<Corpus> {
    let inline = dialog_search_tree::Manifest::default().inline_n as usize;
    let mut facts = Vec::new();
    for at in 0..values {
        let fact = Fact {
            the: "doc/body".parse()?,
            of: format!("doc:{at}").parse()?,
            is: Value::String(format!("{at}:").repeat(inline + 1)),
        };
        facts.push(Instruction::Assert(fact, Cardinality::Many));
    }
    let mut delta = ArchiveDelta::zero();
    let mut corpus = Corpus::empty_in(test_subject());
    corpus
        .apply(blocks, &mut delta, stream::iter(facts))
        .await?;
    blocks.flush(&mut delta);
    Ok(Corpus::at(test_subject(), corpus.root().clone()))
}

/// A scan over large values lets another read through between its rows.
#[dialog_common::test]
async fn it_reads_between_the_rows_of_a_scan(address: SlowObjectsAddress) -> anyhow::Result<()> {
    let values = CONNECTIONS + 1;
    let client = Client::new(&address);
    let blocks = CountingBlocks::new();
    let corpus = large_values(&blocks, values).await?;
    let store = RemoteValues {
        blocks,
        client: client.clone(),
        asked: Arc::default(),
    };
    let selector = Selector::new().the("doc/body".parse()?);
    let rows = corpus.scan(store, spill_cache(), selector);
    read_between_rows(&client, values, rows).await
}

/// A scan in reverse does too.
#[dialog_common::test]
async fn it_reads_between_the_rows_of_a_reverse_scan(
    address: SlowObjectsAddress,
) -> anyhow::Result<()> {
    let values = CONNECTIONS + 1;
    let client = Client::new(&address);
    let blocks = CountingBlocks::new();
    let corpus = large_values(&blocks, values).await?;
    let store = RemoteValues {
        blocks,
        client: client.clone(),
        asked: Arc::default(),
    };
    let selector = Selector::new().the("doc/body".parse()?);
    let rows = corpus.scan_reverse(store, spill_cache(), selector);
    read_between_rows(&client, values, rows).await
}
