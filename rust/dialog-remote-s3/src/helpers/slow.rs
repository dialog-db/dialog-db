//! An HTTP/1.1 server of made-up objects, for tests of how a client reads
//! several at once (native-only).
//!
//! Hand-rolled over a [`TcpListener`]: a test counts what reached the server
//! and which answers were cut off, which a server framework keeps to itself.

use std::io::Write as _;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use dialog_common::helpers::{Provider, Service};
use flate2::Compression;
use flate2::write::GzEncoder;
use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _, BufReader};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;

use super::{LATE, Seen, SlowObjectsAddress};

/// A running server of made-up objects.
pub struct SlowObjects {
    shutdown: oneshot::Sender<()>,
}

#[async_trait]
impl Provider for SlowObjects {
    async fn stop(self) -> anyhow::Result<()> {
        let _ = self.shutdown.send(());
        Ok(())
    }
}

/// The server takes no settings.
#[derive(Debug, Clone, Default)]
pub struct SlowObjectsSettings {}

/// Provisions a server of made-up objects (see [`SlowObjectsAddress`]).
#[dialog_common::provider]
pub async fn slow_objects(
    _settings: SlowObjectsSettings,
) -> anyhow::Result<Service<SlowObjectsAddress, SlowObjects>> {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
    let url = format!("http://{}", listener.local_addr()?);
    let (shutdown, mut stopped) = oneshot::channel();
    let seen = Arc::new(Mutex::new(Seen::default()));
    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = &mut stopped => break,
                accepted = listener.accept() => {
                    if let Ok((stream, _)) = accepted {
                        let seen = seen.clone();
                        // A connection that breaks ends its own task.
                        tokio::spawn(async move { drop(serve(stream, seen).await) });
                    }
                }
            }
        }
    });
    Ok(Service::new(
        SlowObjectsAddress { url },
        SlowObjects { shutdown },
    ))
}

/// Answers the requests of one connection, in turn, until it closes.
async fn serve(stream: TcpStream, seen: Arc<Mutex<Seen>>) -> anyhow::Result<()> {
    let note = |change: fn(&mut Seen)| change(&mut seen.lock().expect("a count never panics"));
    let (reader, mut writer) = stream.into_split();
    let mut reader = BufReader::new(reader);
    loop {
        let mut request = String::new();
        if reader.read_line(&mut request).await? == 0 {
            return Ok(());
        }
        let mut header = String::new();
        let mut unpacks = false;
        while reader.read_line(&mut header).await? > 2 {
            header.make_ascii_lowercase();
            unpacks |= header.starts_with("accept-encoding:") && header.contains("gzip");
            header.clear();
        }
        let mut words = request.split_whitespace();
        let method = words.next().unwrap_or_default();
        let mut path = words.next().unwrap_or_default().split('/').skip(1);
        let (first, name) = (
            path.next().unwrap_or_default(),
            path.next().unwrap_or_default(),
        );
        if method != "GET" {
            writer.write_all(head(0).as_bytes()).await?;
            continue;
        }
        if first == "seen" {
            let body = serde_json::to_vec(&*seen.lock().expect("a count never panics"))?;
            writer.write_all(head(body.len()).as_bytes()).await?;
            writer.write_all(&body).await?;
            continue;
        }

        let size = first.parse()?;
        note(|seen| seen.asked += 1);
        if name.starts_with("late") {
            tokio::time::sleep(LATE).await;
        }
        // Whatever a store or the network to it may do in place of an answer.
        if let Some(status) = name.strip_prefix("status-") {
            let status = status.split('-').next().unwrap_or_default();
            let mut refused = head(0).replacen("200 OK", &format!("{status} Refused"), 1);
            if name.ends_with("packed") {
                refused = says_packed(&refused);
            }
            writer.write_all(refused.as_bytes()).await?;
            continue;
        }
        if name.starts_with("closed") {
            return Ok(());
        }
        if name.starts_with("short") {
            writer.write_all(head(size).as_bytes()).await?;
            writer.write_all(&vec![b'x'; size / 2]).await?;
            return Ok(());
        }
        // Packed for a client that says it unpacks, as a store may do.
        if name.starts_with("packed") && unpacks {
            let mut packer = GzEncoder::new(Vec::new(), Compression::fast());
            packer.write_all(&vec![b'x'; size])?;
            let body = packer.finish()?;
            let head = says_packed(&head(body.len()));
            writer.write_all(head.as_bytes()).await?;
            writer.write_all(&body).await?;
            note(|seen| seen.packed += 1);
            continue;
        }
        let sent = send(&mut reader, &mut writer, size).await;
        note(match sent {
            Ok(()) => |seen| seen.sent += 1,
            Err(_) => |seen| seen.cut += 1,
        });
        sent?;
    }
}

/// Sends an object of `size` bytes, noticing a client that goes away.
async fn send(
    reader: &mut BufReader<OwnedReadHalf>,
    writer: &mut OwnedWriteHalf,
    size: usize,
) -> anyhow::Result<()> {
    writer.write_all(head(size).as_bytes()).await?;
    let chunk = [b'x'; 16 * 1024];
    let mut left = size;
    let mut byte = [0u8];
    while left > 0 {
        let length = left.min(chunk.len());
        tokio::select! {
            biased;
            _ = reader.read(&mut byte) => anyhow::bail!("the client went away"),
            written = writer.write(&chunk[..length]) => left -= written?,
        }
    }
    Ok(())
}

fn head(length: usize) -> String {
    format!(
        "HTTP/1.1 200 OK\r\nContent-Length: {length}\r\nCache-Control: no-store\r\n\
         Access-Control-Allow-Origin: *\r\nAccess-Control-Allow-Headers: *\r\n\r\n"
    )
}

/// `head`, saying that the body is packed.
fn says_packed(head: &str) -> String {
    head.replacen(
        "Cache-Control",
        "Content-Encoding: gzip\r\nCache-Control",
        1,
    )
}
