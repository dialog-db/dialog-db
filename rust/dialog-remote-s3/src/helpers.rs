//! Test helpers for S3 integration testing.
//!
//! Provides [`S3Network`] for testing `Fork<S3, Fx>` capabilities
//! without a full Operator, and address types for passing server
//! configuration into tests.
use dialog_capability::{Capability, Constraint, Effect, Provider};
use dialog_capability::{Fork, ForkInvocation};
use dialog_common::{ConditionalSend, ConditionalSync};
use serde::{Deserialize, Serialize};

use crate::request::IntoRequest;
use crate::s3::{S3, S3Authorization, S3Credential};

// Helpers bind request-at-fork-time because there's no Operator in the loop
// to call Identify/Load<Secret>; the credentials are carried on S3Network.

/// S3 test server connection info with credentials, passed to inner tests.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct S3Address {
    /// The endpoint URL of the running S3 server
    pub endpoint: String,
    /// The bucket name to use for testing
    pub bucket: String,
    /// AWS access key ID
    pub access_key_id: String,
    /// AWS secret access key
    pub secret_access_key: String,
}

/// Public S3 test server connection info (no authentication).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PublicS3Address {
    /// The endpoint URL of the running S3 server
    pub endpoint: String,
    /// The bucket name to use for testing
    pub bucket: String,
}

/// Where a [`slow_objects`](slow::slow_objects) server answers.
///
/// It serves plain HTTP/1.1 and makes its objects up: `<url>/<size>/<name>`
/// is an object of `size` bytes, and one whose name starts with `late`
/// sends its headers [`LATE`] after it was asked for. `<url>/seen` is what
/// it was asked for so far, as [`Seen`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SlowObjectsAddress {
    /// The URL of the server, with no path.
    pub url: String,
}

/// How long an object named `late` keeps its headers back.
pub const LATE: std::time::Duration = std::time::Duration::from_millis(400);

/// What a [`slow_objects`](slow::slow_objects) server was asked for.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Seen {
    /// The objects asked for.
    pub asked: usize,
    /// The objects sent to their last byte.
    pub sent: usize,
    /// The objects whose client went away before the last byte.
    pub cut: usize,
    /// The objects sent packed.
    pub packed: usize,
}

/// Test environment for S3 fork execution.
///
/// Handles `Fork<S3, Fx>` for any effect by building a `ForkInvocation`
/// with the attached credentials and delegating to the S3 site provider.
///
/// # Example
///
/// ```no_run
/// use dialog_remote_s3::helpers::S3Network;
/// use dialog_remote_s3::S3Credential;
///
/// let env = S3Network::new();
/// let env = S3Network::from(S3Credential::new("AKIA...", "secret"));
/// ```
#[derive(Debug, Clone, Default)]
pub struct S3Network {
    /// Optional S3 credentials for authenticated access.
    credentials: Option<S3Credential>,
    /// The site every fork runs through, so concurrent reads through this
    /// environment join one another's in-flight block GETs.
    site: S3,
}

impl S3Network {
    /// Create a new test environment without credentials (public access).
    pub fn new() -> Self {
        Self::default()
    }
}

impl From<S3Credential> for S3Network {
    fn from(credentials: S3Credential) -> Self {
        Self {
            credentials: Some(credentials),
            site: S3::default(),
        }
    }
}

#[dialog_capability::provider]
impl<Fx> Provider<Fork<S3, Fx>> for S3Network
where
    Fx: Effect + 'static,
    Fx::Of: Constraint,
    Fx::Output: ConditionalSend,
    Fork<S3, Fx>: ConditionalSend,
    ForkInvocation<S3, Fx>: ConditionalSend,
    Capability<Fx>: IntoRequest,
    S3: Provider<ForkInvocation<S3, Fx>> + ConditionalSync,
    Self: ConditionalSend + ConditionalSync,
{
    async fn execute(&self, fork: Fork<S3, Fx>) -> Fx::Output {
        let request = fork.capability().to_request();
        let authorization = match self.credentials.clone() {
            Some(credential) => request.attest(credential),
            None => S3Authorization::public(request),
        };
        fork.attest(authorization).perform(&self.site).await
    }
}

#[cfg(not(target_arch = "wasm32"))]
pub mod server;
#[cfg(not(target_arch = "wasm32"))]
pub mod slow;
#[cfg(not(target_arch = "wasm32"))]
pub use server::*;
#[cfg(not(target_arch = "wasm32"))]
pub use slow::*;
