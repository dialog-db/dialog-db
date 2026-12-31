//! Performing an invocation a peer sent.
//!
//! The mirror of `dialog-remote-ucan-s3`'s authorizer, diverging at the
//! last step: where that one redeems a verified invocation for a
//! presigned S3 permit, this one performs the effect against a local
//! store and answers with its output. Everything before that step is the
//! same job and is done the same way.
//!
//! # Three questions, asked in order
//!
//! 1. **Is the invocation real?** It must be addressed to its subject:
//!    a peer answers for the replica it holds, never as itself, so any
//!    other audience is refused. [`InvocationChain::verify`] then walks
//!    the proof chain, checks every signature and every revocation, and
//!    bounds it in time. Nothing else here re-derives any of that.
//! 2. **What does it invoke?** The command path selects the effect and
//!    the arguments rebuild its capability. Both come out of the
//!    *verified* invocation, never from anything sent beside it.
//! 3. **Is the payload the one it named?** For effects that carry bytes,
//!    [`crate::resolve`] finds them in the container and proves they are
//!    what was committed to.
//!
//! Only then does anything run.
//!
//! # What answers with more than a value
//!
//! The blob effects answer with a transfer, and a watch with a state now
//! and a state per change. Neither fits one encoded answer, so
//! [`Responder::answer`] hands back an [`Answer`] that the transport
//! streams: the store's handle for a blob, a [`Watch`] for a watch.
//! A watch's authority is checked again by [`Responder::recheck`] before
//! every delivery, and its cell's changes come from [`Changes`], which
//! the store the responder serves through ([`Announcing`]) tells of
//! every write made through it.

use dialog_capability::{Capability, Provider, Subject};
use dialog_capability::{Constraint, Policy};
use dialog_common::ConditionalSync;
use dialog_did_web::{PerformingResolver, Resolve};
use dialog_effects::prelude::*;
use dialog_effects::{Chain, Method, archive, blob, memory, peer};
use dialog_ucan_core::container::bundle::InvocationBundle;
use dialog_ucan_core::{
    Environment, InvocationChain, VerificationContext, revocation::RevocationChecker,
};
use dialog_varsig::did::Did;
use ipld_core::ipld::Ipld;
use serde::de::DeserializeOwned;
use std::collections::BTreeMap;
use std::sync::Arc;

use crate::changes::{Announcing, Changes, Following};
use crate::wire::{BlobAnswer, Refusal, Response, encode};
use dialog_ucan::Args;

/// What a peer performs invocations against.
///
/// Every effect this module serves, and nothing else — so a type that
/// satisfies it can answer any request that gets past verification, and
/// one that cannot is rejected at compile time rather than by a refusal
/// at run time.
pub trait Store:
    Provider<archive::Get>
    + Provider<archive::Put>
    + Provider<archive::Import>
    + Provider<memory::Resolve>
    + Provider<memory::Publish>
    + Provider<memory::Retract>
    + Provider<blob::Read>
    + Provider<blob::Write>
    + Provider<blob::Import>
    + Provider<peer::Hello>
    + Provider<peer::Spaces>
    + ConditionalSync
{
}

impl<T> Store for T where
    T: Provider<archive::Get>
        + Provider<archive::Put>
        + Provider<archive::Import>
        + Provider<memory::Resolve>
        + Provider<memory::Publish>
        + Provider<memory::Retract>
        + Provider<blob::Read>
        + Provider<blob::Write>
        + Provider<blob::Import>
        + Provider<peer::Hello>
        + Provider<peer::Spaces>
        + ConditionalSync
{
}

/// What a verified invocation turned into.
///
/// Most effects answer with a value and this is a [`Response`]. The blob
/// effects answer with a transfer, and a peer cannot produce one without
/// the stream the request arrived on — which this module deliberately
/// does not know about. So it hands back the store's own handle and
/// lets the transport move the bytes, keeping verification and
/// dispatch in one place and sockets out of it.
pub enum Answer {
    /// Encode this and send it.
    Value(Response),
    /// Announce [`BlobAnswer::Reading`], then send what this yields.
    Reading(blob::BlobReader),
    /// Write the body into this, finish it, then answer with the digest
    /// it returns as [`BlobAnswer::Written`].
    Writing(blob::BlobWriter),
    /// Answer with the cell's state now, then again each time it changes,
    /// for as long as the watch's authority holds: see [`Watch`].
    Watching(Box<Watch>),
}

/// A watch the responder accepted: the cell it follows and the invocation
/// that authorized it, parsed once and kept so its authority can be
/// verified again before every delivery.
pub struct Watch {
    chain: InvocationChain<dialog_varsig::AnySignature>,
    resolve: Capability<memory::Resolve>,
    following: Following,
}

impl Watch {
    /// Wait until the cell may have changed since the last wait returned.
    pub async fn changed(&self) {
        self.following.changed().await
    }
}

impl Answer {
    /// Collapse to a [`Response`] for a caller that cannot stream.
    ///
    /// The loopbacks this crate tests the protocol over are whole
    /// request and whole answer, which is all the value effects need. A
    /// blob asked of one is refused here rather than part-way through a
    /// transfer that was never going to happen.
    pub fn without_stream(self) -> Response {
        match self {
            Answer::Value(response) => response,
            Answer::Reading(_) | Answer::Writing(_) => Response::Refused(Refusal::UnknownCommand(
                "a blob, which needs a channel that streams".into(),
            )),
            Answer::Watching(_) => Response::Refused(Refusal::UnknownCommand(
                "a watch, which needs a channel that streams".into(),
            )),
        }
    }
}

/// Answers invocations against a local store.
///
/// Holds the two policies verification needs and the store performing
/// is done against. Resolution and revocation are the embedder's to
/// choose, exactly as they are for the S3 authorizer: a peer with no
/// revocation index establishes nothing about revocation status, and
/// [`UnverifiedRevocations`] is named so that is not a surprise.
///
/// [`UnverifiedRevocations`]: dialog_ucan_core::UnverifiedRevocations
pub struct Responder<S, Resolver, Revocations = dialog_ucan_core::UnverifiedRevocations> {
    store: Announcing<S>,
    resolver: Arc<Resolver>,
    revocations: Arc<Revocations>,
    recheck: std::time::Duration,
}

/// How often a watch nothing happens to has its authority checked again,
/// by default: the longest a revoked watch stays open while idle.
pub const RECHECK: std::time::Duration = std::time::Duration::from_secs(30);

impl<S, Resolver> Responder<S, Resolver> {
    /// Serve `store`, resolving issuer DIDs through `resolver`.
    pub fn new(store: S, resolver: Resolver) -> Self {
        Self {
            store: Announcing::new(store),
            resolver: Arc::new(resolver),
            revocations: Arc::new(dialog_ucan_core::UnverifiedRevocations),
            recheck: RECHECK,
        }
    }
}

impl<S, Resolver, Revocations> Responder<S, Resolver, Revocations> {
    /// What invocations are performed against. Writes made through it
    /// reach the watches following their cells, so an embedder writing
    /// the same store locally writes through this (or a clone of it).
    pub fn store(&self) -> &Announcing<S> {
        &self.store
    }

    /// Where writes to the store are announced to the watches following
    /// them.
    pub fn changes(&self) -> &Arc<Changes> {
        self.store.changes()
    }

    /// Announce changes through `changes`, shared with whoever else writes.
    pub fn with_changes(mut self, changes: Arc<Changes>) -> Self {
        self.store = Announcing::with_changes(self.store.into_inner(), changes);
        self
    }

    /// How often an idle watch's authority is checked again ([`RECHECK`]).
    pub fn recheck_interval(&self) -> std::time::Duration {
        self.recheck
    }

    /// Check an idle watch's authority every `interval`.
    pub fn with_recheck(mut self, interval: std::time::Duration) -> Self {
        self.recheck = interval;
        self
    }

    /// Check every proof against `revocations` while verifying.
    pub fn with_revocations<Checked>(
        self,
        revocations: Checked,
    ) -> Responder<S, Resolver, Checked> {
        Responder {
            store: self.store,
            resolver: self.resolver,
            revocations: Arc::new(revocations),
            recheck: self.recheck,
        }
    }
}

impl<S, Resolver, Revocations> Responder<S, Resolver, Revocations>
where
    S: Store,
    Resolver: Provider<Resolve> + ConditionalSync,
    Revocations: RevocationChecker + ConditionalSync,
{
    /// Verify a `ctn-v1` container and perform what it invokes.
    ///
    /// Never returns an error: a peer answers a stranger, so every
    /// outcome is a [`Response`] it chooses to send. An effect that
    /// failed is [`Response::Performed`] carrying that failure, because
    /// the peer did run it; everything that stopped short is a
    /// [`Refusal`].
    pub async fn answer(&self, container: &[u8]) -> Answer {
        match self.perform(container).await {
            Ok(answer) => answer,
            Err(refusal) => Answer::Value(Response::Refused(refusal)),
        }
    }

    async fn perform(&self, container: &[u8]) -> Result<Answer, Refusal> {
        let bundle = InvocationBundle::try_from(container)
            .map_err(|error| Refusal::Malformed(format!("not an invocation container: {error}")))?;
        let chain = bundle
            .chain()
            .map_err(|error| Refusal::Malformed(format!("incomplete proofs: {error}")))?;

        self.verify(&chain).await?;

        let subject = chain.subject().clone();
        let args = chain.arguments();
        let command: Vec<&str> = chain.command().0.iter().map(String::as_str).collect();

        match command.as_slice() {
            // A unit effect is constructed, never read: there is
            // nothing in the arguments to deserialize it from.
            ["use", "get", "dialog", "peer", "hello"] => {
                let capability = Subject::from(subject.clone()).reader().peers().hello();
                Ok(Answer::Value(performed(
                    Provider::<peer::Hello>::execute(&self.store, capability).await,
                )))
            }
            // Also a unit effect, and for the same reason: what a peer
            // holds is not something the caller narrows.
            ["use", "get", "dialog", "peer", "spaces"] => {
                let capability = Subject::from(subject.clone()).reader().peers().spaces();
                Ok(Answer::Value(performed(
                    Provider::<peer::Spaces>::execute(&self.store, capability).await,
                )))
            }
            ["use", "get", "archive", "block"] => {
                let capability = archive_claim::<_, archive::Get>(&subject, args)?;
                Ok(Answer::Value(performed(
                    Provider::<archive::Get>::execute(&self.store, capability).await,
                )))
            }
            ["use", "put", "archive", "block"] => {
                self.put(&bundle, &subject, args).await.map(Answer::Value)
            }
            ["use", "get", "memory", "cell"] => {
                // A unit effect is constructed, never read: there is
                // nothing in the arguments to read it from, and asking
                // serde for one fails rather than yielding the only
                // value it could have had.
                let capability = memory_leaf(&subject, args, memory::Resolve)?;
                Ok(Answer::Value(performed(
                    Provider::<memory::Resolve>::execute(&self.store, capability).await,
                )))
            }
            ["use", "get", "memory", "cell", "watch"] => {
                // The watch names its cell exactly as a resolve does, so
                // the resolve it answers with is built from the same
                // arguments. It follows before it first reads, so a write
                // between the two is not missed.
                let resolve = memory_leaf(&subject, args, memory::Resolve)?;
                let following = self.store.changes().follow(
                    subject.clone(),
                    resolve.space().to_string(),
                    resolve.cell().to_string(),
                );
                Ok(Answer::Watching(Box::new(Watch {
                    chain: chain.clone(),
                    resolve,
                    following,
                })))
            }
            ["use", "put", "memory", "cell"] => {
                let capability = self.publish(&bundle, &subject, args)?;
                Ok(Answer::Value(performed(
                    Provider::<memory::Publish>::execute(&self.store, capability).await,
                )))
            }
            ["use", "delete", "memory", "cell"] => {
                let capability = memory_claim::<_, memory::Retract>(&subject, args)?;
                Ok(Answer::Value(performed(
                    Provider::<memory::Retract>::execute(&self.store, capability).await,
                )))
            }
            ["use", "get", "archive", "blob"] => {
                let capability = blob_claim::<_, blob::Read>(&subject, args)?;
                Ok(
                    match Provider::<blob::Read>::execute(&self.store, capability).await {
                        Ok(reader) => Answer::Reading(reader),
                        // The store declining is an answer, so it rides
                        // where a successful one would have.
                        Err(error) => Answer::Value(performed(Err::<BlobAnswer, _>(error))),
                    },
                )
            }
            ["use", "put", "archive", "blob"] => self.write_blob(&subject, args).await,
            _ => Err(Refusal::UnknownCommand(format!("/{}", command.join("/")))),
        }
    }

    /// `blob::Write` and `blob::Import` share `put/archive/blob`, the
    /// same way `archive::Put` and `archive::Import` share
    /// `put/archive/block`. An import commits to a `digest` and a
    /// `size`; an ingest commits to nothing, because its hash is not
    /// known until the bytes have been read. So the arguments tell them
    /// apart, and reading for the import first means a declared digest
    /// is never quietly downgraded to a discovered one — which would
    /// turn a verified replication into an unverified upload.
    async fn write_blob(&self, subject: &Did, args: &Args) -> Result<Answer, Refusal> {
        let outcome = if args.contains_key("digest") {
            let capability = blob_claim::<_, blob::Import>(subject, args)?;
            Provider::<blob::Import>::execute(&self.store, capability).await
        } else {
            let capability = blob_leaf(subject, args, blob::Write)?;
            Provider::<blob::Write>::execute(&self.store, capability).await
        };

        Ok(match outcome {
            Ok(writer) => Answer::Writing(writer),
            Err(error) => Answer::Value(performed(Err::<BlobAnswer, _>(error))),
        })
    }

    /// What the watched cell holds now, as one answer of the watch, and
    /// whether the store failed to say: a failure is the watch's last
    /// answer, and the watcher begins it again.
    pub async fn state(&self, watch: &Watch) -> (Response, bool) {
        let resolved =
            Provider::<memory::Resolve>::execute(&self.store, watch.resolve.clone()).await;
        let failed = resolved.is_err();
        (performed(resolved), failed)
    }

    /// Verify the watch's invocation again, as of now: a delegation that
    /// was revoked or lapsed since the watch began refuses it, and so
    /// does the invocation's own expiry.
    pub async fn recheck(&self, watch: &Watch) -> Result<(), Refusal> {
        self.verify(&watch.chain).await
    }

    async fn verify(
        &self,
        chain: &InvocationChain<dialog_varsig::AnySignature>,
    ) -> Result<(), Refusal> {
        let (audience, subject) = (chain.invocation.audience(), chain.subject());
        if audience != subject {
            return Err(Refusal::Unauthorized(format!(
                "the invocation is addressed to '{audience}', not to its subject '{subject}'"
            )));
        }
        let resolver = PerformingResolver::new(self.resolver.as_ref());
        let environment = Environment::new(chain.proof_store(), resolver, &*self.revocations);
        chain
            .verify(&VerificationContext::new(&environment))
            .await
            .map(|_window| ())
            .map_err(|error| match error {
                // Our own inability to check says nothing about their
                // request, so it must not read as a denial.
                dialog_ucan_core::ContainerError::Configuration(detail) => {
                    Refusal::Internal(format!("could not verify the chain: {detail}"))
                }
                other => Refusal::Unauthorized(other.to_string()),
            })
    }

    /// `archive::Put` and `archive::Import` share the command
    /// `put/archive/block`, so the arguments are what tell them apart: a
    /// put commits to one `digest` and `checksum`, an import to a list
    /// of `checksums`. Reading the list first means a one-block import
    /// stays an import rather than being silently reinterpreted.
    async fn put(
        &self,
        bundle: &InvocationBundle,
        subject: &Did,
        args: &Args,
    ) -> Result<Response, Refusal> {
        if args.contains_key("checksums") {
            let committed: archive::ImportAttenuation = from_args(args)?;
            // The two lists are read as pairs, so a sender that signed a
            // different number of each has not described anything and is
            // refused before a single block is looked up.
            if committed.digests.len() != committed.checksums.len() {
                return Err(Refusal::Malformed(format!(
                    "import signed {} digests and {} checksums",
                    committed.digests.len(),
                    committed.checksums.len()
                )));
            }
            let mut blocks = Vec::with_capacity(committed.checksums.len());
            for (digest, checksum) in committed.digests.iter().zip(&committed.checksums) {
                blocks.push(crate::resolve::block(bundle, digest, checksum).map_err(unresolved)?);
            }
            let capability = archive_leaf(subject, args, archive::Import { blocks })?;
            return Ok(performed(
                Provider::<archive::Import>::execute(&self.store, capability).await,
            ));
        }

        let committed: archive::PutAttenuation = from_args(args)?;
        let block = crate::resolve::block(bundle, &committed.digest, &committed.checksum)
            .map_err(unresolved)?;
        let capability = archive_leaf(subject, args, archive::Put { block })?;
        Ok(performed(
            Provider::<archive::Put>::execute(&self.store, capability).await,
        ))
    }

    fn publish(
        &self,
        bundle: &InvocationBundle,
        subject: &Did,
        args: &Args,
    ) -> Result<Capability<memory::Publish>, Refusal> {
        let committed: memory::PublishAttenuation = from_args(args)?;
        let content = crate::resolve::at(bundle, &committed.checksum)
            .map_err(unresolved)?
            .to_vec();
        memory_leaf(
            subject,
            args,
            memory::Publish {
                content,
                when: committed.when,
            },
        )
    }
}

/// Encode an effect's output, which is itself a `Result` — a failure of
/// the effect belongs inside [`Response::Performed`], not beside it.
fn performed<T: serde::Serialize>(output: T) -> Response {
    match encode("output", &output) {
        Ok(bytes) => Response::Performed(bytes),
        Err(error) => Response::Refused(Refusal::Internal(error.to_string())),
    }
}

fn unresolved(error: crate::resolve::ResolveError) -> Refusal {
    match error {
        crate::resolve::ResolveError::Impostor { .. } => Refusal::Unauthorized(error.to_string()),
        other => Refusal::Malformed(other.to_string()),
    }
}

/// Read one value out of the invocation's arguments.
fn from_args<T: DeserializeOwned>(args: &Args) -> Result<T, Refusal> {
    let map: BTreeMap<String, Ipld> = args
        .iter()
        .map(|(key, value)| {
            Ipld::try_from(value)
                .map(|ipld| (key.clone(), ipld))
                .map_err(|error| Refusal::Malformed(format!("unresolved promise '{key}': {error}")))
        })
        .collect::<Result<_, _>>()?;
    ipld_core::serde::from_ipld(Ipld::Map(map))
        .map_err(|error| Refusal::Malformed(format!("arguments do not fit the command: {error}")))
}

/// `Subject -> Use -> V -> Archive -> Catalog -> Block -> leaf`, with
/// the leaf given rather than read from the arguments — which is how an
/// effect that carries bytes is rebuilt around the bytes that were
/// resolved. `V` is the verb the leaf's own `Of` fixes.
fn archive_leaf<V, Fx>(subject: &Did, args: &Args, leaf: Fx) -> Result<Capability<Fx>, Refusal>
where
    V: Method,
    V::Of: Constraint,
    Subject: Chain<V>,
    Fx: Policy<Of = archive::Block<V>>,
    <Fx as Constraint>::Capability: dialog_capability::Ability,
{
    let catalog: archive::Catalog<V> = from_args(args)?;
    Ok(Chain::<V>::under(Subject::from(subject.clone()))
        .attenuate(archive::Archive::<V>::new())
        .attenuate(catalog)
        .attenuate(archive::Block::<V>::new())
        .attenuate(leaf))
}

fn archive_claim<V, Fx>(subject: &Did, args: &Args) -> Result<Capability<Fx>, Refusal>
where
    V: Method,
    V::Of: Constraint,
    Subject: Chain<V>,
    Fx: Policy<Of = archive::Block<V>> + DeserializeOwned,
    <Fx as Constraint>::Capability: dialog_capability::Ability,
{
    let leaf: Fx = from_args(args)?;
    archive_leaf(subject, args, leaf)
}

/// `Subject -> Use -> V -> Archive -> Blob -> leaf`.
///
/// No catalog: a blob is addressed by its own hash, so there is
/// nothing naming where it lives.
fn blob_leaf<V, Fx>(subject: &Did, _args: &Args, leaf: Fx) -> Result<Capability<Fx>, Refusal>
where
    V: Method,
    V::Of: Constraint,
    Subject: Chain<V>,
    Fx: Policy<Of = blob::Blob<V>>,
    <Fx as Constraint>::Capability: dialog_capability::Ability,
{
    Ok(Chain::<V>::under(Subject::from(subject.clone()))
        .attenuate(archive::Archive::<V>::new())
        .attenuate(blob::Blob::<V>::new())
        .attenuate(leaf))
}

fn blob_claim<V, Fx>(subject: &Did, args: &Args) -> Result<Capability<Fx>, Refusal>
where
    V: Method,
    V::Of: Constraint,
    Subject: Chain<V>,
    Fx: Policy<Of = blob::Blob<V>> + DeserializeOwned,
    <Fx as Constraint>::Capability: dialog_capability::Ability,
{
    let leaf: Fx = from_args(args)?;
    blob_leaf(subject, args, leaf)
}

/// `Subject -> Use -> V -> Memory -> Space -> Cell -> leaf`.
fn memory_leaf<V, Fx>(subject: &Did, args: &Args, leaf: Fx) -> Result<Capability<Fx>, Refusal>
where
    V: Method,
    V::Of: Constraint,
    Subject: Chain<V>,
    Fx: Policy<Of = memory::Cell<V>>,
    <Fx as Constraint>::Capability: dialog_capability::Ability,
{
    let space: memory::Space<V> = from_args(args)?;
    let cell: memory::Cell<V> = from_args(args)?;
    Ok(Chain::<V>::under(Subject::from(subject.clone()))
        .attenuate(memory::Memory::<V>::new())
        .attenuate(space)
        .attenuate(cell)
        .attenuate(leaf))
}

fn memory_claim<V, Fx>(subject: &Did, args: &Args) -> Result<Capability<Fx>, Refusal>
where
    V: Method,
    V::Of: Constraint,
    Subject: Chain<V>,
    Fx: Policy<Of = memory::Cell<V>> + DeserializeOwned,
    <Fx as Constraint>::Capability: dialog_capability::Ability,
{
    let leaf: Fx = from_args(args)?;
    memory_leaf(subject, args, leaf)
}

#[cfg(test)]
mod tests;
