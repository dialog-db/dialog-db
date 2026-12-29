//! S3-compatible remote storage backend for dialog-db.
//!
//! This crate provides the [`S3`] site type, credential/address types,
//! and credential-based access control for S3-compatible storage services.
//!
//! # Core Types
//!
//! - [`Address`] - S3 endpoint/bucket/region + URL resolution
//! - [`S3Credential`] - Direct S3 authentication (SigV4 signed)
//! - [`S3`] - Site marker implementing `Provider<Fork<S3, Fx>>` for HTTP execution
//! - [`S3Authorization`] - Authorization material wrapping optional credentials
//!
//! # Example
//!
//! ```no_run
//! use dialog_remote_s3::{Address, S3Credential, S3Request};
//! use dialog_effects::prelude::*;
//! use dialog_capability::{Subject, did};
//!
//! # async fn example() -> Result<(), Box<dyn std::error::Error>> {
//! let address = Address::builder("https://s3.us-east-1.amazonaws.com")
//!     .region("us-east-1")
//!     .bucket("my-bucket")
//!     .build()?;
//!
//! let subject = did!("key:zSubject");
//!
//! let credential = S3Credential::new(
//!     "AKIAIOSFODNN7EXAMPLE",
//!     "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
//! );
//!
//! let capability = Subject::from(subject)
//!     .reader()
//!     .archive()
//!     .catalog("blobs")
//!     .get([0u8; 32]);
//!
//! let auth = S3Request::from(&capability).attest(credential);
//! let permit = auth.redeem(&address).await?;
//! println!("Presigned URL: {}", permit.url);
//! # Ok(())
//! # }
//! ```

mod client;
mod error;
mod fetch;
mod packed;
pub mod request;
pub mod s3;

pub use dialog_common::flight;

#[cfg(feature = "helpers")]
pub mod helpers;

pub use client::http_client;
pub use error::{AuthorizationFormatError, PermitRejection, S3Error};
#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
pub use fetch::{Opened, open};
pub use packed::{BLOCK_ENCODING, UNPACKED_LIMIT, UNPACKS, whole};
pub use request::{IntoRequest, Precondition, RequestMethod, S3Request};
pub use request::{archive, memory};
pub use s3::*;
