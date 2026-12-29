//! The exchange with the access service: one request whose
//! `Authorization` header carries the signed invocation and whose body
//! carries the bytes the operation stores, answered with the
//! operation's outcome: the status the object route would have given,
//! the object's version, and the bytes a read asked for.

use dialog_capability::access::AuthorizeError;
use dialog_effects::Rejection;
use dialog_effects::blob::{BlobError, BlobReader, BlobSource};
use dialog_remote_s3::{BLOCK_ENCODING, S3Error, http_client, whole};
use dialog_remote_ucan_s3::UcanAuthorization;
use dialog_ucan_core::{Container, ContainerError, InvocationChain, Tag};
use dialog_varsig::AnySignature;
use futures::channel::oneshot;

use crate::address::UcanAddress;

/// The `Authorization` scheme an invocation travels under.
pub const SCHEME: &str = "UCAN";

/// The media type of an object's bytes: what a write's body carries and
/// what a read's answer carries.
pub const OBJECT_MEDIA_TYPE: &str = "application/octet-stream";

/// The media type of a permit, which is what a service that does not
/// perform operations answers an invocation with, and which this
/// exchange has no use for.
const PERMIT_MEDIA_TYPE: &str = "application/cbor";

/// How much of a refusal body is read for its reason.
const MAX_ERROR_BODY_BYTES: usize = 8 * 1024;

/// The slowest upload a request is given time for, in bytes per second:
/// about 128 kbit/s, below what a poor mobile link sustains.
const SLOWEST_UPLOAD: u64 = 16 * 1024;

/// How long a request carrying `payload` bytes waits for the service to
/// begin answering: `answer`, the time an invocation over the socket
/// waits ([`Liveness::answer`](crate::socket::Liveness::answer)), plus
/// the time the payload takes to upload at [`SLOWEST_UPLOAD`].
///
/// A request is not otherwise bounded, and one sent on a connection the
/// network silently dropped (a NAT or a mobile network that forgot an
/// idle pooled connection, a laptop that changed networks) is never
/// answered and never fails: whatever waits on it, a sync and every sync
/// queued behind it, waits for minutes. Given up on, it is answered as
/// unavailable, to be tried again with an invocation of its own, and the
/// request is aborted, which drops the connection it was sent on.
pub(crate) fn deadline(answer: std::time::Duration, payload: usize) -> std::time::Duration {
    answer + std::time::Duration::from_millis(payload as u64 * 1000 / SLOWEST_UPLOAD)
}

/// How long a read waits for the service to begin answering before it
/// is sent again, beside the one still waiting, and the most times it is
/// sent. The time does not run before the last copy is sent: one that a
/// browser holds back until its reader waits is not late while it is held.
///
/// A connection the network forgot (see [`deadline`]) looks, to the
/// client, like any other idle one, and the client sends on it again.
/// A read is safe to send twice: whichever copy is answered first is
/// taken and the others are aborted. The copies carry one invocation, so
/// a service that remembers what was presented refuses every copy after
/// the first that reaches it; such a refusal is passed over while a copy
/// is still waiting, since the copy it refers to will be answered.
///
/// Each copy goes out on a connection the ones before are not holding.
/// When fewer connections were forgotten than a browser keeps to the
/// service, a copy soon lands on a live one. When all of them were,
/// the copies hold every connection the browser allows, and the last
/// copy waits until the first gives up at its deadline, then goes out
/// on a new connection: the read is answered once, not after a deadline
/// for each forgotten connection.
const RESEND_READ_AFTER: std::time::Duration = std::time::Duration::from_secs(3);
/// One more than the connections a browser keeps open to one host over
/// HTTP/1.1, so that when every one of them was forgotten the last copy
/// opens a new one.
const MOST_READ_COPIES: usize = 7;

/// [`invoke`] a read, which carries no payload and changes nothing,
/// sending it again every [`RESEND_READ_AFTER`] while no copy has been
/// answered, or at once when every copy sent has failed, up to
/// [`MOST_READ_COPIES`] copies. The first answer is taken; when every
/// copy failed, the last failure is.
pub(crate) async fn read(
    answer: std::time::Duration,
    address: &UcanAddress,
    authorization: &UcanAuthorization,
) -> Result<Answer, S3Error> {
    use futures::StreamExt;
    use futures::future::{Either, select};
    use futures::stream::FuturesUnordered;
    use std::pin::pin;

    let mut copies = FuturesUnordered::new();
    let copy = || {
        let (leaving, left) = oneshot::channel();
        (ask(answer, address, authorization, leaving), left)
    };
    let (first, mut left) = copy();
    copies.push(first);
    let mut sent = 1;
    loop {
        let next = {
            let late = pin!(async {
                // A copy that failed before it was sent never says that it
                // was, and its failure is here already.
                let _ = (&mut left).await;
                dialog_common::time::sleep(RESEND_READ_AFTER).await;
            });
            match select(copies.next(), late).await {
                Either::Left((answered, _)) => Some(answered),
                Either::Right(_) => None,
            }
        };
        match next {
            // A copy that reached the service after another did is refused
            // as replayed, the same invocation presented twice; the one
            // that reached it first is answered. A refusal is taken only
            // once no copy is left waiting.
            Some(Some(Ok(answered))) if answered.is_refusal() && !copies.is_empty() => {}
            Some(Some(Ok(answered))) => return Ok(answered),
            Some(Some(Err(failed))) if copies.is_empty() => {
                if sent == MOST_READ_COPIES {
                    return Err(failed);
                }
                let again = copy();
                copies.push(again.0);
                left = again.1;
                sent += 1;
            }
            // Another copy is still waiting for its answer.
            Some(Some(Err(_))) => {}
            Some(None) => unreachable!("a copy is always waiting while none was answered"),
            None if sent < MOST_READ_COPIES => {
                let again = copy();
                copies.push(again.0);
                left = again.1;
                sent += 1;
            }
            None => {}
        }
    }
}

/// The `Authorization` header value that carries `container`: the
/// scheme, a space, and the container in the spec's text serialization,
/// gzipped when that comes out shorter.
pub fn credential(container: Container) -> Result<String, ContainerError> {
    let plain = container.clone().encode(Tag::Base64Url)?;
    let packed = container.encode(Tag::Base64UrlGzip)?;
    let encoded = if packed.len() < plain.len() {
        packed
    } else {
        plain
    };
    let text = String::from_utf8(encoded).map_err(|e| ContainerError::Invocation(e.to_string()))?;
    Ok(format!("{SCHEME} {text}"))
}

/// Whether an `Authorization` header value uses the UCAN scheme.
pub fn is_credential(value: &str) -> bool {
    value
        .trim_start()
        .split_once(char::is_whitespace)
        .is_some_and(|(scheme, _)| scheme.eq_ignore_ascii_case(SCHEME))
}

/// The container an `Authorization` header value carries.
pub fn credential_container(value: &str) -> Result<Container, ContainerError> {
    let (scheme, rest) = value
        .trim()
        .split_once(char::is_whitespace)
        .ok_or_else(|| {
            ContainerError::Invocation("the credential names a scheme and nothing after it".into())
        })?;
    if !scheme.eq_ignore_ascii_case(SCHEME) {
        return Err(ContainerError::Invocation(format!(
            "the credential's scheme is {scheme}, not {SCHEME}"
        )));
    }
    Container::decode(rest.trim_start().as_bytes())
}

/// An operation's answer: the status the object route would have given,
/// the object's version when the operation has one, and the body, as a
/// response carried it or as a socket's frame did.
pub(crate) struct Answer {
    pub status: u16,
    pub etag: Option<String>,
    body: Body,
}

/// Where an answer's body is.
enum Body {
    /// In a response, still to be read.
    Response(reqwest::Response),
    /// In a response that is read whether or not anybody waits: a read's,
    /// in a browser.
    #[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
    Opened(dialog_remote_s3::Opened),
    /// Read already: a frame carries it whole.
    Bytes(Vec<u8>),
}

impl std::fmt::Debug for Answer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Answer")
            .field("status", &self.status)
            .field("etag", &self.etag)
            .finish_non_exhaustive()
    }
}

impl Answer {
    /// The answer a socket's frame carries: the same status, version and
    /// body a response would have.
    pub fn framed(status: u16, version: Option<String>, body: Vec<u8>) -> Self {
        Self {
            status,
            etag: version,
            body: Body::Bytes(body),
        }
    }

    /// Whether the status reports success.
    pub fn is_success(&self) -> bool {
        (200..300).contains(&self.status)
    }

    /// Whether the service refused the request on access grounds.
    pub fn is_refusal(&self) -> bool {
        matches!(self.status, 401 | 403)
    }

    /// The whole body.
    pub async fn bytes(self) -> Result<Vec<u8>, S3Error> {
        match self.body {
            Body::Response(response) => Ok(whole(response).await?.to_vec()),
            #[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
            Body::Opened(opened) => Ok(opened.bytes().await?.to_vec()),
            Body::Bytes(bytes) => Ok(bytes),
        }
    }

    /// The body as a stream of chunks.
    pub fn source(self) -> BlobReader {
        match self.body {
            Body::Response(response) => Box::new(Source::from_response(response)),
            #[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
            Body::Opened(opened) => Box::new(Source {
                stream: Box::pin(futures_util::stream::once(async move {
                    let body = opened.bytes().await;
                    body.map(|bytes| bytes.to_vec())
                        .map_err(|e| BlobError::Storage(e.to_string()))
                })),
            }),
            Body::Bytes(bytes) => Box::new(Source {
                stream: Box::pin(futures_util::stream::once(async move { Ok(bytes) })),
            }),
        }
    }

    /// The reason the request was refused, as the service sent it.
    pub async fn refusal(self) -> S3Error {
        let status = self.status;
        let body = self.bytes().await.unwrap_or_default();
        read_refusal(status, &body)
    }

    /// The object's version, which every successful answer to a cell
    /// operation carries.
    pub fn version(&self) -> Result<String, S3Error> {
        self.etag.clone().ok_or_else(|| {
            S3Error::Serialization("the answer carries no ETag for the version".to_string())
        })
    }
}

/// Send the invocation to the service and read how it answered.
///
/// The invocation rides in `Authorization`, the payload is the body,
/// and `Accept` names the object's media type, which is what the
/// outcome of an operation is answered as.
///
/// A service that does not speak this exchange gives itself away in
/// one of two ways, and each is answered with an error that says so: a
/// permit in place of the outcome, from a service that verified the
/// invocation but performs nothing; or a refusal to read the request,
/// from a service that looks for the invocation in the body.
///
/// A service that has not begun answering by the [`deadline`] for
/// `answer` and the payload is given up on, as a transport failure.
pub(crate) async fn invoke(
    answer: std::time::Duration,
    address: &UcanAddress,
    authorization: &UcanAuthorization,
    payload: Option<Vec<u8>>,
) -> Result<Answer, S3Error> {
    let response = sending(answer, address, authorization, payload)?.await?;
    let (status, headers) = (response.status(), response.headers().clone());
    answered(address, status, &headers, Body::Response(response)).await
}

/// [`invoke`] a read, once, telling `leaving` when it is sent. Its answer
/// is an object, which its reader may leave for later.
#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
async fn ask(
    answer: std::time::Duration,
    address: &UcanAddress,
    authorization: &UcanAuthorization,
    leaving: oneshot::Sender<()>,
) -> Result<Answer, S3Error> {
    // Nobody is left to tell where the read was dropped.
    let _ = leaving.send(());
    invoke(answer, address, authorization, None).await
}

/// [`invoke`] a read, once, telling `leaving` when it is sent. Its answer
/// is an object, which its reader may leave for later, and in a browser a large body left unread holds its
/// connection: six of them stop every other request to the service. So the
/// body is read on beside the reader (see [`dialog_remote_s3::open`]).
///
/// Where much lies unread already the read is sent only once its reader
/// waits, and the time it has for its answer begins then.
#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
async fn ask(
    answer: std::time::Duration,
    address: &UcanAddress,
    authorization: &UcanAuthorization,
    leaving: oneshot::Sender<()>,
) -> Result<Answer, S3Error> {
    let sending = sending(answer, address, authorization, None)?;
    let opened = dialog_remote_s3::open(async move {
        // Nobody is left to tell where the read was dropped.
        let _ = leaving.send(());
        sending.await
    })
    .await?;
    let (status, headers) = (opened.status, opened.headers.clone());
    answered(address, status, &headers, Body::Opened(opened)).await
}

/// The request that carries the invocation and `payload`, sent once it is
/// polled, and given up on at its [`deadline`].
fn sending(
    answer: std::time::Duration,
    address: &UcanAddress,
    authorization: &UcanAuthorization,
    payload: Option<Vec<u8>>,
) -> Result<impl Future<Output = Result<reqwest::Response, S3Error>> + use<>, S3Error> {
    let limit = deadline(answer, payload.as_ref().map_or(0, Vec::len));
    let chain = authorization.invocation().chain();
    let url = labeled(address.endpoint(), chain);
    let credential =
        credential(Container::from(chain)).map_err(|e| S3Error::Serialization(e.to_string()))?;

    let mut request = http_client()
        .post(url)
        .header("Authorization", credential)
        .header("Accept", OBJECT_MEDIA_TYPE);
    // A block may come packed. A browser asks for that by itself, and a blob
    // is handed on as it arrives, so nothing here would unpack it.
    let block = chain
        .command()
        .0
        .iter()
        .eq(["use", "get", "archive", "block"]);
    if block && cfg!(not(target_arch = "wasm32")) {
        request = request.header("Accept-Encoding", BLOCK_ENCODING);
    }
    if let Some(payload) = payload {
        request = request
            .header("Content-Type", OBJECT_MEDIA_TYPE)
            .body(payload);
    }
    Ok(async move {
        let Some(sent) = crate::socket::within(limit, request.send()).await else {
            return Err(S3Error::Transport(format!(
                "the service did not begin answering within {} ms",
                limit.as_millis()
            )));
        };
        Ok(sent?)
    })
}

/// What the service at `address` answered, by its head: the answer, or the
/// error of a service that does not speak this exchange.
async fn answered(
    address: &UcanAddress,
    status: reqwest::StatusCode,
    headers: &reqwest::header::HeaderMap,
    body: Body,
) -> Result<Answer, S3Error> {
    let status = status.as_u16();
    let said = |name: &str| headers.get(name).and_then(|value| value.to_str().ok());
    let etag = said("etag").map(|value| value.trim_matches('"').to_string());
    let content_type = said("content-type").unwrap_or_default();

    if (200..300).contains(&status) && content_type.starts_with(PERMIT_MEDIA_TYPE) {
        return Err(does_not_perform(
            address,
            "it answered a permit in place of the outcome",
        ));
    }
    let answer = Answer { status, etag, body };
    if status == 400 {
        let mut body = answer.bytes().await?;
        body.truncate(MAX_ERROR_BODY_BYTES);
        if let Ok(AuthorizeError::Malformed { detail }) = serde_json::from_slice(&body) {
            return Err(does_not_perform(
                address,
                &format!("it did not read the invocation from the request: {detail}"),
            ));
        }
        return Err(read_refusal(status, &body));
    }
    Ok(answer)
}

/// The endpoint with the invocation's command and subject in its query,
/// as `cmd` and `sub`.
///
/// The service ignores them; they are for whoever reads a network log,
/// where every request to the endpoint otherwise looks the same. Only
/// the command and the subject go there, not the arguments: a browser
/// keys its preflight cache by URL, so a session's worth of requests
/// must share a handful of URLs to share a handful of preflights. Both
/// values are made of characters a query carries as they are, so they
/// read in a log as they read here.
pub(crate) fn labeled(endpoint: &str, chain: &InvocationChain<AnySignature>) -> String {
    let separator = if endpoint.contains('?') { '&' } else { '?' };
    format!(
        "{endpoint}{separator}cmd={}&sub={}",
        chain.command(),
        chain.subject().as_str()
    )
}

/// The error for a service that does not speak this exchange.
fn does_not_perform(address: &UcanAddress, evidence: &str) -> S3Error {
    S3Error::Rejected(Rejection::Unclassified {
        detail: format!(
            "the service at {} does not perform invocations: {evidence}",
            address.endpoint()
        ),
    })
}

/// Read the reason a request was refused, as the permit flow does: the
/// reason travels as itself, so nothing here knows a vocabulary of wire
/// names, and an older responder degrades to "something went wrong".
pub(crate) fn read_refusal(status: u16, body: &[u8]) -> S3Error {
    let bounded = &body[..body.len().min(MAX_ERROR_BODY_BYTES)];

    if let Ok(reason) = serde_json::from_slice::<AuthorizeError>(bounded) {
        return S3Error::Authorization(reason);
    }
    if let Ok(reason) = serde_json::from_slice::<Rejection>(bounded) {
        return S3Error::Rejected(reason);
    }

    S3Error::Rejected(Rejection::Unclassified {
        detail: format!("responder answered {status} with no reason we could read"),
    })
}

/// A stream of decoded byte chunks.
trait ByteChunks:
    futures_util::Stream<Item = Result<Vec<u8>, BlobError>> + dialog_common::ConditionalSend
{
}
impl<T> ByteChunks for T where
    T: futures_util::Stream<Item = Result<Vec<u8>, BlobError>> + dialog_common::ConditionalSend
{
}

/// An answer's body as chunks: the response's own chunks on native,
/// the whole body as one chunk on the web, where the fetch backend
/// reads bodies whole.
struct Source {
    stream: std::pin::Pin<Box<dyn ByteChunks>>,
}

impl Source {
    fn from_response(response: reqwest::Response) -> Self {
        #[cfg(not(target_arch = "wasm32"))]
        let stream: std::pin::Pin<Box<dyn ByteChunks>> = {
            use futures_util::StreamExt as _;
            Box::pin(response.bytes_stream().map(|chunk| {
                chunk
                    .map(|bytes| bytes.to_vec())
                    .map_err(|e| BlobError::Storage(e.to_string()))
            }))
        };
        #[cfg(target_arch = "wasm32")]
        let stream: std::pin::Pin<Box<dyn ByteChunks>> =
            Box::pin(futures_util::stream::once(async move {
                response
                    .bytes()
                    .await
                    .map(|bytes| bytes.to_vec())
                    .map_err(|e| BlobError::Storage(e.to_string()))
            }));
        Self { stream }
    }
}

#[cfg_attr(not(target_arch = "wasm32"), async_trait::async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait::async_trait(?Send))]
impl BlobSource for Source {
    async fn next(&mut self) -> Result<Option<Vec<u8>>, BlobError> {
        use futures_util::StreamExt as _;
        self.stream.next().await.transpose()
    }
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::*;

    #[dialog_common::test]
    fn it_carries_a_container_under_the_ucan_scheme() {
        let container = Container::new(vec![vec![1, 2, 3], vec![4, 5, 6]]);
        let value = credential(container.clone()).unwrap();
        assert!(value.starts_with("UCAN "), "{value}");
        assert!(is_credential(&value));
        assert!(is_credential("ucan Cabc"), "the scheme is case-insensitive");
        assert!(!is_credential("Bearer abc"));
        assert!(!is_credential("UCAN"), "a scheme alone carries nothing");
        assert_eq!(credential_container(&value).unwrap(), container);
    }

    #[dialog_common::test]
    fn it_reads_the_container_in_either_text_form() {
        let container = Container::new(vec![vec![9u8; 64]]);
        for tag in [
            Tag::Base64Url,
            Tag::Base64UrlGzip,
            Tag::Base64,
            Tag::Base64Gzip,
        ] {
            let text = String::from_utf8(container.clone().encode(tag).unwrap()).unwrap();
            let parsed = credential_container(&format!("UCAN {text}")).unwrap();
            assert_eq!(parsed, container, "{tag:?}");
        }
    }

    #[dialog_common::test]
    fn it_rejects_a_credential_under_another_scheme() {
        assert!(credential_container("Bearer abc").is_err());
        assert!(credential_container("UCAN").is_err());
        assert!(credential_container("UCAN Z").is_err());
    }
}
