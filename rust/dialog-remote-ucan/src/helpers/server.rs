//! A loopback access service: [`Access`] over a [`MemoryStore`], behind
//! a small HTTP server, provisioned for cross-target tests. Request
//! bodies reach the layer as they arrive and a blob read's answer
//! leaves as its source yields, so the streaming paths are the ones
//! the tests drive.
//!
//! Beside it, the service's socket: a [`Session`] per connection, told
//! of every cell the store writes, which is how a watch over the socket
//! learns of a change made over HTTP or over another connection.

use std::convert::Infallible;
use std::sync::Arc;

use bytes::Bytes;
use dialog_common::helpers::{Provider, Service};
use dialog_effects::blob::{BlobError, BlobReader, BlobSource};
use http_body_util::combinators::UnsyncBoxBody;
use http_body_util::{BodyExt as _, Full, StreamBody};
use hyper::body::{Frame, Incoming};
use hyper::server::conn::http1;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use tokio::net::TcpListener;

use dialog_capability::{Capability, Did, Provider as Perform, Subject};
use dialog_common::time::{self, UNIX_EPOCH};
use dialog_effects::archive::{self, ArchiveError};
use dialog_effects::blob::{self, BlobWriter};
use dialog_effects::memory::prelude::{CellScope, PublishExt as _, RetractExt as _};
use dialog_effects::memory::{self, CellState, Edition, MemoryError, Version};
use futures_util::{SinkExt as _, StreamExt as _};
use tokio::sync::{broadcast, watch};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::handshake::server::{
    ErrorResponse, Request as Handshake, Response as Accepted,
};
use tokio_tungstenite::tungstenite::http::HeaderValue;

use super::{MemoryStore, UcanServiceAddress};
use crate::server::{Access, Answer, Content, Payload, Request as AccessRequest};
use crate::socket::{Change, PING, PONG, SUBPROTOCOL, Session};

/// How long a watch's authority stands, once found to hold, before it is
/// checked again on delivering to it.
const RECHECK: std::time::Duration = std::time::Duration::from_secs(30);

/// A running access service over an in-memory store.
pub struct UcanServer {
    /// The endpoint URL the service listens at.
    pub endpoint: String,
    /// The URL of the service's socket.
    pub socket: String,
    /// The store the service performs operations against.
    pub store: MemoryStore,
    shutdown_tx: tokio::sync::oneshot::Sender<()>,
    socket_shutdown_tx: tokio::sync::oneshot::Sender<()>,
    /// Tells every open socket to close.
    closing: watch::Sender<bool>,
}

struct ServerState {
    access: Access<Announcing>,
    max_body_bytes: u64,
    fault: Fault,
    /// How many times the fault has been played out.
    faulted: std::sync::atomic::AtomicUsize,
    /// How many requests reached the endpoint, preflights aside, which a
    /// `GET` of it answers.
    asked: std::sync::atomic::AtomicUsize,
}

/// A failure the service plays out, so a test can see what a client does
/// when its connection fails the ways real ones do. Each fails the socket
/// but [`Fault::Unanswered`], [`Fault::Slow`] and [`Fault::Broken`], which
/// fail the endpoint, and the other answers as always.
#[derive(Debug, Clone, Default)]
pub enum Fault {
    /// Nothing fails.
    #[default]
    None,
    /// The first `times` connections that carry a watch are cut by the
    /// service, `after` the first watch on each began, without a word: what
    /// a deploy, or a Durable Object that was evicted, does to a client.
    Cut {
        /// How long after its first watch began a connection is cut.
        after: std::time::Duration,
        /// How many connections are cut.
        times: usize,
    },
    /// The first `times` connections go silent `after` each opened: the
    /// service neither answers anything on them, pings included, nor
    /// closes them, as a connection that went half-open looks to a client.
    Freeze {
        /// How long after it opened a connection goes silent.
        after: std::time::Duration,
        /// How many connections go silent.
        times: usize,
    },
    /// The first `times` publishes that arrive over the socket are carried
    /// out, and their connection cut before they are answered: a write
    /// that landed and was lost in flight.
    LosePublish {
        /// How many publishes are lost.
        times: usize,
    },
    /// `times` requests to the endpoint, beginning with the one numbered
    /// `from` (the first is 0), are read and never answered, their
    /// connection held open: requests sent on pooled connections the
    /// network forgot, as a NAT does quiet ones.
    Unanswered {
        /// How many requests are answered before the first that is not.
        from: usize,
        /// How many requests go unanswered.
        times: usize,
    },
    /// `times` requests to the endpoint, beginning with the one numbered
    /// `from`, are carried out at once and answered `by` later: a service
    /// that is slow, not gone.
    Slow {
        /// How many requests are answered at once before the first that
        /// is slow.
        from: usize,
        /// How many requests are slow.
        times: usize,
        /// How long each waits for its answer.
        by: std::time::Duration,
    },
    /// Every body streamed from the endpoint, a blob's, breaks off after
    /// its first chunk: a service or a network that went away in the
    /// middle of an answer.
    Broken,
}

impl ServerState {
    /// Whether the request to the endpoint arriving now is one of the
    /// `times` beginning with the one numbered `from`.
    fn numbered(&self, from: usize, times: usize) -> bool {
        let request = self
            .faulted
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        (from..from + times).contains(&request)
    }

    /// Whether the fault is played out once more.
    fn fault_again(&self, times: usize) -> bool {
        self.faulted
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
            < times
    }
}

/// Whether `bytes` is a frame invoking a publish, whose command is a write
/// of the cell: `/use/put/memory/cell`.
fn publishes(bytes: &[u8]) -> bool {
    let Ok(crate::socket::Request::Invoke { container, .. }) =
        crate::socket::Request::decode(bytes)
    else {
        return false;
    };
    dialog_ucan_core::Container::from_bytes(&container)
        .ok()
        .and_then(|container| dialog_ucan_core::InvocationChain::try_from(container).ok())
        .is_some_and(|chain| {
            chain
                .command()
                .0
                .iter()
                .map(String::as_str)
                .eq(["use", "put", "memory", "cell"])
        })
}

/// A cell the store wrote, and what it now holds.
#[derive(Debug, Clone)]
struct Changed {
    subject: Did,
    space: String,
    cell: String,
    state: CellState,
}

/// The store, telling every open connection of each cell it writes.
#[derive(Debug, Clone)]
struct Announcing {
    store: MemoryStore,
    changes: broadcast::Sender<Changed>,
}

impl UcanServer {
    /// Start the service on a free loopback port, refusing bodies over
    /// `max_body_bytes`.
    pub async fn start(max_body_bytes: u64) -> anyhow::Result<Self> {
        Self::start_with(max_body_bytes, Fault::None).await
    }

    /// Start the service on a free loopback port, refusing bodies over
    /// `max_body_bytes`, its socket playing out `fault`.
    pub async fn start_with(max_body_bytes: u64, fault: Fault) -> anyhow::Result<Self> {
        Self::start_with_clock(max_body_bytes, fault, 0).await
    }

    /// Start the service on a free loopback port, refusing bodies over
    /// `max_body_bytes`, its socket playing out `fault`, and its clock
    /// reading `clock_offset` seconds ahead of the system's.
    pub async fn start_with_clock(
        max_body_bytes: u64,
        fault: Fault,
        clock_offset: i64,
    ) -> anyhow::Result<Self> {
        let store = MemoryStore::default();
        let (changes, _) = broadcast::channel(64);
        let state = Arc::new(ServerState {
            access: Access::new(Announcing {
                store: store.clone(),
                changes: changes.clone(),
            })
            .with_clock(move || now_s().saturating_add_signed(clock_offset)),
            max_body_bytes,
            fault,
            faulted: Default::default(),
            asked: Default::default(),
        });

        let socket_state = state.clone();
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let endpoint = format!("http://{}", listener.local_addr()?);
        let (shutdown_tx, mut shutdown_rx) = tokio::sync::oneshot::channel::<()>();

        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = &mut shutdown_rx => break,
                    accepted = listener.accept() => {
                        let Ok((stream, _)) = accepted else { continue };
                        let state = state.clone();
                        tokio::spawn(async move {
                            let service = hyper::service::service_fn(move |req| {
                                let state = state.clone();
                                async move { handle(req, state).await }
                            });
                            let _ = http1::Builder::new()
                                .serve_connection(TokioIo::new(stream), service)
                                .await;
                        });
                    }
                }
            }
        });

        let sockets = TcpListener::bind("127.0.0.1:0").await?;
        let socket = format!("ws://{}/", sockets.local_addr()?);
        let (socket_shutdown_tx, mut socket_shutdown_rx) = tokio::sync::oneshot::channel::<()>();
        let (closing, closed) = watch::channel(false);
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = &mut socket_shutdown_rx => break,
                    accepted = sockets.accept() => {
                        let Ok((stream, _)) = accepted else { continue };
                        let state = socket_state.clone();
                        let changes = changes.subscribe();
                        tokio::spawn(serve_socket(stream, state, changes, closed.clone()));
                    }
                }
            }
        });

        Ok(Self {
            endpoint,
            socket,
            store,
            shutdown_tx,
            socket_shutdown_tx,
            closing,
        })
    }
}

/// One connection to the socket: a session answering its frames, and
/// delivering each change the store announces to the watches it began,
/// until either side closes it or the service stops.
// The handshake callback's error type is tungstenite's, not ours.
#[allow(clippy::result_large_err)]
async fn serve_socket(
    stream: tokio::net::TcpStream,
    state: Arc<ServerState>,
    mut changes: broadcast::Receiver<Changed>,
    mut closed: watch::Receiver<bool>,
) {
    let speaks = |request: &Handshake, mut response: Accepted| -> Result<Accepted, ErrorResponse> {
        let asked = request
            .headers()
            .get_all("Sec-WebSocket-Protocol")
            .iter()
            .filter_map(|value| value.to_str().ok())
            .flat_map(|value| value.split(','))
            .any(|protocol| protocol.trim() == SUBPROTOCOL);
        if asked {
            response.headers_mut().insert(
                "Sec-WebSocket-Protocol",
                HeaderValue::from_static(SUBPROTOCOL),
            );
        }
        Ok(response)
    };
    let Ok(socket) = tokio_tungstenite::accept_hdr_async(stream, speaks).await else {
        return;
    };
    let (mut sink, mut source) = socket.split();
    let mut session = Session::new();
    // When this connection fails, if the fault fails it.
    // When this connection fails, if the fault fails it: a freeze counts
    // from when the connection opened, a cut from when the first watch on
    // it began, so a test knows the watch is on the connection it cuts.
    let mut failing = match state.fault {
        Fault::Freeze { after, times } if state.fault_again(times) => {
            Some(tokio::time::Instant::now() + after)
        }
        _ => None,
    };
    let mut cut = matches!(state.fault, Fault::Cut { .. });
    // A fault due already fails the connection before anything on it is
    // answered: a timer due now does not fire before the first frame.
    if failing.is_some_and(|at| at <= tokio::time::Instant::now()) {
        freeze(&mut source, &mut closed).await;
        return;
    }
    let fails =
        tokio::time::sleep_until(failing.unwrap_or_else(|| {
            tokio::time::Instant::now() + std::time::Duration::from_secs(86400)
        }));
    tokio::pin!(fails);
    loop {
        let delivered = tokio::select! {
            // In this order, so a fault that is due fails the connection
            // before a frame that arrived with it is answered.
            biased;
            // The flag only ever turns on: any change is the service
            // stopping.
            _ = closed.changed() => {
                let _ = sink.send(Message::Close(None)).await;
                break;
            }
            () = &mut fails, if failing.is_some() => {
                if let Fault::Freeze { .. } = state.fault {
                    freeze(&mut source, &mut closed).await;
                }
                // Cut: drop the connection without a close.
                return;
            }
            message = source.next() => match message {
                Some(Ok(Message::Binary(bytes))) => {
                    if let Fault::LosePublish { times } = state.fault
                        && publishes(&bytes)
                        && state.fault_again(times)
                    {
                        // Carry it out, then go before answering.
                        let _ = session.receive(&state.access, &bytes).await;
                        return;
                    }
                    let reply = session.receive(&state.access, &bytes).await;
                    if cut
                        && matches!(reply, Some(crate::socket::Reply::State { .. }))
                        && let Fault::Cut { after, times } = state.fault
                    {
                        cut = false;
                        if state.fault_again(times) {
                            let at = tokio::time::Instant::now() + after;
                            failing = Some(at);
                            fails.as_mut().reset(at);
                        }
                    }
                    reply.into_iter().collect()
                }
                // A ping is answered as a hibernating service answers it,
                // without reading it as a frame.
                Some(Ok(Message::Text(text))) if text.as_str() == PING => {
                    if sink.send(Message::text(PONG)).await.is_err() {
                        return;
                    }
                    Vec::new()
                }
                Some(Ok(Message::Close(_))) | Some(Err(_)) | None => break,
                Some(Ok(_)) => Vec::new(),
            },
            change = changes.recv() => match change {
                Ok(change) => deliver(&mut session, &state, &change).await,
                // Changes were missed: what each watched cell holds now is
                // delivered instead, so no watch misses the last state its
                // cell reached.
                Err(broadcast::error::RecvError::Lagged(_)) => {
                    let mut cells: Vec<(Did, String, String)> = session
                        .watches()
                        .map(|watch| {
                            (
                                watch.subject().clone(),
                                watch.space().to_string(),
                                watch.cell().to_string(),
                            )
                        })
                        .collect();
                    cells.sort();
                    cells.dedup();
                    let mut delivered = Vec::new();
                    for (subject, space, cell) in cells {
                        let resolve =
                            CellScope::new(Subject::from(subject.clone()), &space, &cell).resolve();
                        let Ok(state_now) =
                            Perform::<memory::Resolve>::execute(&state.access.provider().store, resolve)
                                .await
                        else {
                            continue;
                        };
                        let change = Changed {
                            subject,
                            space,
                            cell,
                            state: state_now,
                        };
                        delivered.extend(deliver(&mut session, &state, &change).await);
                    }
                    delivered
                }
                Err(broadcast::error::RecvError::Closed) => break,
            },
        };
        for reply in delivered {
            if sink.send(Message::binary(reply.encode())).await.is_err() {
                return;
            }
        }
    }
}

/// Read what comes and answer none of it, until the client goes or the
/// service stops: a connection gone silent, as a client sees one.
async fn freeze(
    source: &mut futures_util::stream::SplitStream<
        tokio_tungstenite::WebSocketStream<tokio::net::TcpStream>,
    >,
    closed: &mut watch::Receiver<bool>,
) {
    loop {
        tokio::select! {
            _ = closed.changed() => return,
            message = source.next() => match message {
                Some(Ok(Message::Close(_))) | Some(Err(_)) | None => return,
                Some(Ok(_)) => {}
            },
        }
    }
}

/// Deliver `change` to the session's watches that follow its cell.
async fn deliver(
    session: &mut Session,
    state: &ServerState,
    change: &Changed,
) -> Vec<crate::socket::Reply> {
    session
        .deliver(
            &state.access,
            Change {
                subject: &change.subject,
                space: &change.space,
                cell: &change.cell,
                state: &change.state,
            },
            RECHECK,
            state.access.now(),
        )
        .await
}

fn now_s() -> u64 {
    time::now()
        .duration_since(UNIX_EPOCH)
        .map(|since| since.as_secs())
        .unwrap_or_default()
}

impl Announcing {
    fn announce(&self, subject: &Did, space: &str, cell: &str, state: CellState) {
        // Nobody listening is not a failure: there is no watch to tell.
        let _ = self.changes.send(Changed {
            subject: subject.clone(),
            space: space.to_string(),
            cell: cell.to_string(),
            state,
        });
    }
}

#[dialog_capability::provider]
impl Perform<archive::Get> for Announcing {
    async fn execute(
        &self,
        capability: Capability<archive::Get>,
    ) -> Result<Option<Vec<u8>>, ArchiveError> {
        Perform::<archive::Get>::execute(&self.store, capability).await
    }
}

#[dialog_capability::provider]
impl Perform<archive::Put> for Announcing {
    async fn execute(&self, capability: Capability<archive::Put>) -> Result<(), ArchiveError> {
        Perform::<archive::Put>::execute(&self.store, capability).await
    }
}

#[dialog_capability::provider]
impl Perform<blob::Read> for Announcing {
    async fn execute(
        &self,
        capability: Capability<blob::Read>,
    ) -> Result<BlobReader, blob::BlobError> {
        Perform::<blob::Read>::execute(&self.store, capability).await
    }
}

#[dialog_capability::provider]
impl Perform<blob::Import> for Announcing {
    async fn execute(
        &self,
        capability: Capability<blob::Import>,
    ) -> Result<BlobWriter, blob::BlobError> {
        Perform::<blob::Import>::execute(&self.store, capability).await
    }
}

#[dialog_capability::provider]
impl Perform<memory::Resolve> for Announcing {
    async fn execute(
        &self,
        capability: Capability<memory::Resolve>,
    ) -> Result<Option<Edition<Vec<u8>>>, MemoryError> {
        Perform::<memory::Resolve>::execute(&self.store, capability).await
    }
}

#[dialog_capability::provider]
impl Perform<memory::Publish> for Announcing {
    async fn execute(
        &self,
        capability: Capability<memory::Publish>,
    ) -> Result<Version, MemoryError> {
        let subject = capability.subject().clone();
        let space = capability.space().to_string();
        let cell = capability.cell().to_string();
        let content = capability.content().to_vec();
        let version = Perform::<memory::Publish>::execute(&self.store, capability).await?;
        self.announce(
            &subject,
            &space,
            &cell,
            Some(Edition {
                content,
                version: version.clone(),
            }),
        );
        Ok(version)
    }
}

#[dialog_capability::provider]
impl Perform<memory::Retract> for Announcing {
    async fn execute(&self, capability: Capability<memory::Retract>) -> Result<(), MemoryError> {
        let subject = capability.subject().clone();
        let space = capability.space().to_string();
        let cell = capability.cell().to_string();
        Perform::<memory::Retract>::execute(&self.store, capability).await?;
        self.announce(&subject, &space, &cell, None);
        Ok(())
    }
}

type Body = UnsyncBoxBody<Bytes, std::io::Error>;

fn respond(status: StatusCode) -> hyper::http::response::Builder {
    Response::builder()
        .status(status)
        .header("Access-Control-Allow-Origin", "*")
        .header("Access-Control-Allow-Methods", "POST, OPTIONS")
        .header(
            "Access-Control-Allow-Headers",
            "Authorization, Content-Type, Accept",
        )
        .header(
            "Access-Control-Expose-Headers",
            "Content-Type, ETag, Retry-After",
        )
        .header("Cache-Control", "no-store")
}

fn body(bytes: impl Into<Bytes>) -> Body {
    Full::new(bytes.into())
        .map_err(|never| match never {})
        .boxed_unsync()
}

/// A response body streamed from a blob source, chunk by chunk.
fn streamed(source: BlobReader) -> Body {
    let chunks = futures_util::stream::unfold(source, |mut source| async move {
        match source.next().await {
            Ok(Some(chunk)) => Some((Ok(Frame::data(Bytes::from(chunk))), source)),
            Ok(None) => None,
            Err(error) => Some((Err(std::io::Error::other(error.to_string())), source)),
        }
    });
    StreamBody::new(chunks).boxed_unsync()
}

/// A source that breaks off after its first chunk ([`Fault::Broken`]).
struct BrokenSource(Option<BlobReader>);

#[async_trait::async_trait]
impl BlobSource for BrokenSource {
    async fn next(&mut self) -> Result<Option<Vec<u8>>, BlobError> {
        match self.0.take() {
            Some(mut source) => source.next().await,
            None => {
                // Once the head and the first chunk went out.
                time::sleep(std::time::Duration::from_millis(200)).await;
                Err(BlobError::Storage("broken off".into()))
            }
        }
    }
}

/// A request body as the layer reads it: chunk by chunk, as it arrives.
struct IncomingSource {
    body: Incoming,
}

#[async_trait::async_trait]
impl BlobSource for IncomingSource {
    async fn next(&mut self) -> Result<Option<Vec<u8>>, BlobError> {
        loop {
            match self.body.frame().await {
                None => return Ok(None),
                Some(Err(error)) => return Err(BlobError::Storage(error.to_string())),
                Some(Ok(frame)) => {
                    if let Ok(data) = frame.into_data() {
                        return Ok(Some(data.to_vec()));
                    }
                }
            }
        }
    }
}

async fn handle(
    req: Request<Incoming>,
    state: Arc<ServerState>,
) -> Result<Response<Body>, Infallible> {
    if req.method() == Method::OPTIONS {
        return Ok(respond(StatusCode::NO_CONTENT).body(body("")).unwrap());
    }
    if req.method() == Method::GET {
        let asked = state.asked.load(std::sync::atomic::Ordering::SeqCst);
        return Ok(respond(StatusCode::OK)
            .header("Cache-Control", "no-store")
            .body(body(asked.to_string()))
            .unwrap());
    }
    state
        .asked
        .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    match state.fault {
        Fault::Unanswered { from, times } if state.numbered(from, times) => {
            return std::future::pending().await;
        }
        Fault::Slow { from, times, by } if state.numbered(from, times) => {
            let response = serve(req, state).await;
            tokio::time::sleep(by).await;
            return response;
        }
        _ => {}
    }
    serve(req, state).await
}

/// Answer a request to the endpoint.
async fn serve(
    req: Request<Incoming>,
    state: Arc<ServerState>,
) -> Result<Response<Body>, Infallible> {
    if req.method() != Method::POST {
        return Ok(respond(StatusCode::METHOD_NOT_ALLOWED)
            .body(body("Method not allowed"))
            .unwrap());
    }

    let authorization = req
        .headers()
        .get("authorization")
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    let declared = req
        .headers()
        .get("content-length")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok());
    if declared.is_some_and(|declared| declared > state.max_body_bytes) {
        return Ok(too_large(state.max_body_bytes));
    }
    let payload: BlobReader = Box::new(IncomingSource {
        body: req.into_body(),
    });
    let request = AccessRequest::new(authorization.as_deref()).payload(Payload::Stream(payload));
    let response = match state.access.handle(request).await {
        Answer::Performed(response) => response,
        Answer::Refused(refusal) => refusal.into_response(),
        Answer::Unsupported => {
            return Ok(respond(StatusCode::NOT_ACCEPTABLE)
                .header("Content-Type", "application/json")
                .body(body(
                    r#"{"kind":"Unsupported","detail":"this service performs operations only; send an invocation under the UCAN scheme"}"#,
                ))
                .unwrap());
        }
    };
    let mut builder = respond(StatusCode::from_u16(response.status).expect("a valid status"))
        .header("Content-Type", response.content_type);
    if let Some(version) = &response.version {
        builder = builder.header("ETag", format!("\"{version}\""));
    }
    if let Some(seconds) = response.retry_after {
        builder = builder.header("Retry-After", seconds.to_string());
    }
    let content = match response.body {
        Content::Bytes(bytes) => body(bytes),
        Content::Stream(source) if matches!(state.fault, Fault::Broken) => {
            streamed(Box::new(BrokenSource(Some(source))))
        }
        Content::Stream(source) => streamed(source),
    };
    Ok(builder.body(content).unwrap())
}

fn too_large(limit: u64) -> Response<Body> {
    respond(StatusCode::PAYLOAD_TOO_LARGE)
        .header("Content-Type", "application/json")
        .body(body(format!(
            r#"{{"error":{{"code":"PAYLOAD_TOO_LARGE","message":"request body exceeds the {limit}-byte limit"}}}}"#
        )))
        .unwrap()
}

#[async_trait::async_trait]
impl Provider for UcanServer {
    async fn stop(self) -> anyhow::Result<()> {
        let _ = self.shutdown_tx.send(());
        let _ = self.socket_shutdown_tx.send(());
        // The sockets already open are the service's too: close them, so
        // a stopped service delivers nothing more.
        let _ = self.closing.send(true);
        Ok(())
    }
}

/// How to provision the service.
#[derive(Debug, Clone)]
pub struct UcanSettings {
    /// The largest request body the service reads. Defaults to 32 MiB,
    /// room for any block a write carries.
    pub max_body_bytes: u64,
    /// A failure the service's socket plays out. Defaults to none.
    pub fault: Fault,
    /// How many seconds the service's clock reads ahead of the system's,
    /// or behind it when negative: a service whose clock its clients do
    /// not share. Defaults to none.
    pub clock_offset: i64,
}

impl Default for UcanSettings {
    fn default() -> Self {
        Self {
            max_body_bytes: 32 * 1024 * 1024,
            fault: Fault::None,
            clock_offset: 0,
        }
    }
}

/// Start an access service over an in-memory store.
#[dialog_common::provider]
pub async fn ucan(
    settings: UcanSettings,
) -> anyhow::Result<Service<UcanServiceAddress, UcanServer>> {
    let server = UcanServer::start_with_clock(
        settings.max_body_bytes,
        settings.fault,
        settings.clock_offset,
    )
    .await?;
    let address = UcanServiceAddress {
        endpoint: server.endpoint.clone(),
        socket: server.socket.clone(),
    };
    Ok(Service::new(address, server))
}
