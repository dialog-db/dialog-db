#![warn(missing_docs)]
// The tests exercise the one-shot `.commit().publish().perform(..)` a
// commit used to be, which keeps failing on a lost race as it did.
#![cfg_attr(test, allow(deprecated))]
#![warn(clippy::absolute_paths)]
#![warn(clippy::default_trait_access)]
#![warn(clippy::fallible_impl_from)]
#![warn(clippy::panicking_unwrap)]
#![warn(clippy::unused_async)]
#![deny(clippy::partial_pub_fields)]
#![deny(clippy::unnecessary_self_imports)]
#![cfg_attr(not(test), warn(clippy::large_futures))]
#![cfg_attr(not(test), deny(clippy::panic))]

//! Peers: the runtime capability environment for Dialog. One type, built
//! over a key, a storage and the branch of a repository that holds the
//! peer's own state; a worker is a peer with grants from another. See
//! [`Peer`].

pub use dialog_identity::*;

mod peer;
pub use peer::{
    Acting, Allowance, BranchPeerExt, Built, Discovery, Local, Mode, OpenFuture, Peer, PeerBuilder,
    PeerError, PeerKey, PeerSpace, Runtime, Session, Step, StepBound, StepFuture, Unset, Upgraded,
    With,
};
pub use peer::{
    Add, Conceal, Delegate, ForgetSecret, HandOver, HeldHandOver, HeldReference, HeldRevoke,
    HeldShare, KeepSecret, OpenVault, Reveal, RevealSecret, Rotate, SecretReference, SpaceVaultExt,
    Vault, VaultReference,
};

/// Test helpers: unique names, peers over volatile storage, sample data.
#[cfg(any(test, feature = "helpers"))]
pub mod helpers;
