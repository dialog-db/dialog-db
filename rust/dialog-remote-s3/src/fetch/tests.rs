//! Reads whose readers do not come back for a while, over HTTP/1.1. In a
//! browser each of these stopped every other read before a request went on
//! without its reader; natively they pin that nothing changed.

use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use dialog_capability::{Provider, Subject, did};
use dialog_common::time::sleep;
use dialog_common::{Buffer, ConditionalSend, Held, Holds, Priority, Scheduler};
use dialog_corpus::helpers::CountingBlocks;
use dialog_corpus::tree::{Corpus, CorpusExt as _, spill_cache};
use dialog_corpus::{ArchiveDelta, Cardinality, Fact, Instruction, Selector, Value};
use dialog_effects::Rejection;
use dialog_effects::archive::{self, ArchiveError, Get};
use dialog_effects::blob::{self, BlobError, Read};
use dialog_effects::prelude::*;
use dialog_search_tree::helpers::test_subject;
use futures_util::future::{Either, join, join_all, select};
use futures_util::{FutureExt as _, StreamExt as _, stream};

use crate::helpers::{LATE, Seen, SlowObjectsAddress};
use crate::s3::{Permit, S3, S3Invocation};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// More than a browser buffers of a response nobody reads.
const LARGE: usize = 2_390_000;

/// So large that four pass the budget for unread bodies.
const HUGE: usize = 5_000_000;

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
        Ok(self.bytes(size, name).await?.map_or(0, |block| block.len()))
    }

    /// The bytes of the same.
    async fn bytes(&self, size: usize, name: String) -> anyhow::Result<Option<Vec<u8>>> {
        let capability = Subject::from(did!("key:zSlowObjects"))
            .reader()
            .archive()
            .catalog("index")
            .get([4u8; 32]);
        let permit = self.permit(&format!("{size}/{name}"));
        let invocation = S3Invocation::<Get>::new(permit, capability);
        Ok(Provider::<S3Invocation<Get>>::execute(&self.site, invocation).await?)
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
        packed: 0,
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

/// What is asked for ahead is bounded while its readers are away, also when
/// they look in and leave again; and nothing is asked for twice.
#[dialog_common::test]
async fn it_bounds_what_it_asks_for_ahead(address: SlowObjectsAddress) -> anyhow::Result<()> {
    const READS: usize = 40;
    let client = Client::new(&address);
    let mut left: Vec<_> = (0..READS)
        .map(|at| Some(Box::pin(client.block(HUGE, format!("left-{at}")))))
        .collect();
    let mut taken = 0;
    for visit in 0..3 {
        for slot in &mut left {
            let Some(read) = slot else { continue };
            if let Some(answer) = read.as_mut().now_or_never() {
                assert_eq!(answer?, HUGE);
                taken += 1;
                *slot = None;
            }
        }
        sleep(LATE * 3).await;
        #[cfg(not(target_arch = "wasm32"))]
        let _ = visit;
        #[cfg(target_arch = "wasm32")]
        {
            use super::browser::{ASKED_AHEAD, UNREAD_BUDGET, unread};
            let bound = UNREAD_BUDGET + (ASKED_AHEAD * HUGE) as u64;
            assert!(unread() <= bound, "{} bytes held", unread());
            if visit == 0 {
                let asked = client.seen().await?.asked;
                assert!((asked * HUGE) as u64 <= bound, "{asked} asked for ahead");
            }
        }
    }
    // Another read is not held up by what waits.
    assert_eq!(in_time(client.block(HUGE, "next".into())).await?, HUGE);
    let rest = join_all(left.into_iter().flatten());
    for read in in_time(async { Ok(rest.await) }).await? {
        assert_eq!(read?, HUGE);
        taken += 1;
    }
    assert_eq!(taken, READS);
    #[cfg(target_arch = "wasm32")]
    assert_eq!(super::browser::unread(), 0, "every share is given back");
    assert_eq!(client.seen().await?.asked, READS + 1);
    Ok(())
}

/// The bound holds too while another read of the same scheduler waits,
/// which polls the requests of the readers that are away. That read is
/// answered, and so are they, each asked for once.
#[dialog_common::test]
async fn it_bounds_what_it_asks_for_ahead_beside_a_read_that_waits(
    address: SlowObjectsAddress,
) -> anyhow::Result<()> {
    const READS: usize = 40;
    let client = Client::new(&address);
    let scheduler = Scheduler::<&'static str, String, Result<usize, String>>::new(64);
    let read = |name: String| {
        let client = client.clone();
        scheduler.join("server", name.clone(), Priority::Demand, move || async move {
            (client.block(HUGE, name).await).map_err(|error| error.to_string())
        })
    };
    let mut left: Vec<_> = (0..READS)
        .map(|at| Box::pin(read(format!("left-{at}"))))
        .collect();
    leave(&mut left).await;

    for at in 0..3 {
        let next = in_time(async { Ok(read(format!("next-{at}")).await) }).await?;
        assert_eq!(next, Ok(HUGE));
        sleep(LATE).await;
    }
    #[cfg(target_arch = "wasm32")]
    {
        use super::browser::{ASKED_AHEAD, UNREAD_BUDGET, unread};
        let bound = UNREAD_BUDGET + (ASKED_AHEAD * HUGE) as u64;
        assert!(unread() <= bound, "{} bytes held", unread());
        let asked = client.seen().await?.asked - 3;
        assert!((asked * HUGE) as u64 <= bound, "{asked} asked for ahead");
    }
    for read in in_time(async { Ok(join_all(left).await) }).await? {
        assert_eq!(read, Ok(HUGE));
    }
    assert_eq!(client.seen().await?.asked, READS + 3);
    Ok(())
}

/// Reads dropped at any point leave nothing counted behind.
#[dialog_common::test]
async fn it_counts_nothing_for_reads_that_are_dropped(
    address: SlowObjectsAddress,
) -> anyhow::Result<()> {
    let client = Client::new(&address);
    for wait in [0, 10, 100, 500, 1_000] {
        let mut left: Vec<_> = (0..24)
            .map(|at| Box::pin(client.block(HUGE, format!("dropped-{wait}-{at}"))))
            .collect();
        for read in &mut left {
            assert!(read.as_mut().now_or_never().is_none());
        }
        sleep(Duration::from_millis(wait)).await;
        drop(left);
        sleep(Duration::from_millis(50)).await;
        #[cfg(target_arch = "wasm32")]
        assert_eq!(super::browser::counted(), (0, 0), "after {wait} ms");
    }
    assert_eq!(in_time(client.block(HUGE, "next".into())).await?, HUGE);
    Ok(())
}

/// A consumer slower than its reads asks for each object once.
#[dialog_common::test]
async fn it_asks_once_for_a_slow_consumer(address: SlowObjectsAddress) -> anyhow::Result<()> {
    const READS: usize = 30;
    let client = Client::new(&address);
    let reads = (0..READS).map(|at| client.blob(HUGE, format!("slow-{at}")));
    let mut rows = Box::pin(stream::iter(reads).buffered(16));
    let mut taken = 0;
    while let Some(row) = in_time(async { Ok(rows.next().await) }).await? {
        assert_eq!(row?, HUGE);
        taken += 1;
        sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(taken, READS);
    assert_eq!(client.seen().await?.asked, READS);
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
async fn read_between_rows<Row, Error: std::fmt::Display>(
    client: &Client,
    values: usize,
    rows: impl futures_util::Stream<Item = Result<Row, Error>> + ConditionalSend,
) -> anyhow::Result<()> {
    let mut rows = Box::pin(rows);
    let first = rows.next().await;
    assert!(first.is_some_and(|row| row.is_ok()));
    assert_eq!(in_time(client.blob(LARGE, "between".into())).await?, LARGE);
    let mut taken = 1;
    while let Some(row) = in_time(async { Ok(rows.next().await) }).await? {
        row.map_err(|error| anyhow::anyhow!("{error}"))?;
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

/// What goes wrong reaches the reader, one that waits and one that was away
/// when it went wrong, for more reads than are asked for ahead; and nothing
/// stays counted for it, so the next read is answered.
#[dialog_common::test]
async fn it_tells_the_reader_what_went_wrong(address: SlowObjectsAddress) -> anyhow::Result<()> {
    const READS: usize = 20;
    let client = Client::new(&address);
    for wrong in [
        "short",
        "closed",
        "status-500",
        "status-401",
        "status-403",
        "status-404",
    ] {
        for away in [false, true] {
            let told = format!("{wrong}, away {away}");
            let name = |at| format!("{wrong}-{away}-{at}");
            let mut blocks: Vec<_> = (0..READS)
                .map(|at| Box::pin(client.block(LARGE, name(at))))
                .collect();
            let mut blobs: Vec<_> = (0..READS)
                .map(|at| Box::pin(client.blob(LARGE, name(at))))
                .collect();
            if away {
                leave(&mut blocks).await;
                leave(&mut blobs).await;
            }
            let reads = join(join_all(blocks), join_all(blobs));
            let (blocks, blobs) = in_time(async { Ok(reads.await) }).await?;
            for block in blocks {
                match wrong {
                    // No block is there, which is no error.
                    "status-404" => assert_eq!(block?, 0, "{told}"),
                    _ => {
                        let error = block.expect_err(&told).downcast::<ArchiveError>()?;
                        let expected = match wrong {
                            "status-401" | "status-403" => {
                                matches!(error, ArchiveError::Authorization(_))
                            }
                            // A connection lost before or within the answer:
                            // the remote did not answer.
                            "short" | "closed" => matches!(
                                error,
                                ArchiveError::Rejected(Rejection::Unavailable { .. })
                            ),
                            _ => matches!(error, ArchiveError::Storage(_)),
                        };
                        assert!(expected, "{told}: {error:?}");
                    }
                }
            }
            for blob in blobs {
                let error = blob.expect_err(&told).downcast::<BlobError>()?;
                let expected = match wrong {
                    "status-404" => matches!(error, BlobError::NotFound(_)),
                    "status-401" | "status-403" => matches!(error, BlobError::Authorization(_)),
                    "short" | "closed" => {
                        matches!(error, BlobError::Rejected(Rejection::Unavailable { .. }))
                    }
                    _ => matches!(error, BlobError::Storage(_)),
                };
                assert!(expected, "{told}: {error:?}");
            }
            #[cfg(target_arch = "wasm32")]
            assert_eq!(super::browser::counted(), (0, 0), "{told}");
        }
    }
    assert_eq!(in_time(client.block(LARGE, "next".into())).await?, LARGE);
    Ok(())
}

/// A block the store sends packed is read as the bytes its hash names, natively
/// as in a browser, and a client that can unpack one says so.
#[dialog_common::test]
async fn it_reads_a_block_sent_packed(address: SlowObjectsAddress) -> anyhow::Result<()> {
    let client = Client::new(&address);
    let block = client.bytes(LARGE, "packed".into()).await?;
    let block = block.expect("the block is there");
    assert_eq!(
        Buffer::from(block).blake3_hash(),
        Buffer::from(vec![b'x'; LARGE]).blake3_hash()
    );
    assert_eq!(client.seen().await?.packed, 1, "it was sent packed");
    Ok(())
}

/// A small answer that unpacks past the limit is refused, and is no reason to
/// ask again. Native only: a browser unpacks an answer itself, to whatever
/// size, before this crate sees it, so there is nothing here to limit there.
/// What a browser does with a packed block `it_reads_a_block_sent_packed` pins.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_refuses_a_block_that_unpacks_past_the_limit(
    address: SlowObjectsAddress,
) -> anyhow::Result<()> {
    let client = Client::new(&address);
    let limit = crate::UNPACKED_LIMIT;
    assert_eq!(client.block(limit, "packed-most".into()).await?, limit);

    let refused = client.block(4 * limit, "packed-more".into()).await;
    let error = refused.expect_err("refused").downcast::<ArchiveError>()?;
    assert!(
        matches!(&error, ArchiveError::Storage(why) if why.contains("unpacks to more than")),
        "{error:?}"
    );

    // The limit is on what unpacks: a block sent plain may be larger.
    let plain = client.block(limit + 1, "plain".into()).await?;
    assert_eq!(plain, limit + 1);
    Ok(())
}

/// A refusal that says its body is packed, and has none, is still read as the
/// refusal it is. Native only: a browser unpacks before this crate sees the
/// answer. What it makes of a refusal `it_tells_the_reader_what_went_wrong` pins.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_the_status_of_a_refusal_said_to_be_packed(
    address: SlowObjectsAddress,
) -> anyhow::Result<()> {
    let client = Client::new(&address);
    let missing = client.bytes(LARGE, "status-404-packed".into()).await?;
    assert_eq!(missing, None);

    let refused = client.bytes(LARGE, "status-403-packed".into()).await;
    let error = refused.expect_err("refused").downcast::<ArchiveError>()?;
    assert!(matches!(error, ArchiveError::Authorization(_)), "{error:?}");
    Ok(())
}

/// A blob is handed on as it arrives, so a read of one asks for it plain.
/// Native only: a browser asks for every object packed, and unpacks it.
/// Reading a blob there `it_reads_past_blobs_left_unread` pins.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_asks_for_a_blob_plain(address: SlowObjectsAddress) -> anyhow::Result<()> {
    let client = Client::new(&address);
    assert_eq!(client.blob(LARGE, "packed".into()).await?, LARGE);
    assert_eq!(client.seen().await?.packed, 0);
    Ok(())
}
