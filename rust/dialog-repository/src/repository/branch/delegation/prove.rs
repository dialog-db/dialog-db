//! Chain search over retained delegations.
//!
//! The tree-backed counterpart of the certificate store's
//! [`prove`](dialog_capability::access::CertificateStore::prove), searching
//! the `dialog.ucan/*` facts instead of listing and decoding stored
//! certificate files. The walk considers **slim candidates** read from the
//! facts (issuer, subject, command, validity bounds) and only fetches and
//! decodes an envelope at admission time:
//!
//! - a **direct** candidate (issuer = subject) is admitted the moment it is
//!   seen, so the common case reads one envelope no matter how many
//!   delegations are retained;
//! - an **indirect** candidate is deferred until every direct candidate of
//!   the hop has been tried, preserving the direct-first preference of the
//!   certificate-store walk;
//! - a candidate whose subject, command cover, or validity window already
//!   fails on the facts is skipped without touching its envelope.
//!
//! Each queue entry carries the principals already on its path, so a cyclic
//! delegation graph cannot loop the walk; `MAX_DEPTH` still bounds honest
//! depth exactly like the certificate-store walk.

use dialog_capability::access::{AuthorizeError, Certificate as _, Proof as _, TimeRange};
use dialog_capability::{ANY_SUBJECT, Did, Fork, Provider};
use dialog_common::{ConditionalSend, ConditionalSync};
use dialog_corpus::tree::CorpusNode;
use dialog_corpus::{Entity, Fact, Selector, Value};
use dialog_effects::archive::Load as ArchiveLoad;
use dialog_effects::archive::{Get, Put};
use dialog_effects::blob::Load as BlobLoad;
use dialog_effects::blob::{Import as BlobImport, Read as BlobRead};
use dialog_effects::memory::Resolve;
use dialog_search_tree::nodes;
use dialog_ucan::{Scope, UcanCertificate, UcanDelegation, UcanProof};
use dialog_ucan_core::DelegationChain;
use dialog_ucan_core::command::Command;
use dialog_ucan_core::subject::Subject as UcanSubject;
use futures_util::StreamExt as _;
use ipld_core::cid::Cid;
use std::collections::HashSet;
use std::fmt::Display;

use super::{
    DELEGATION_AUDIENCE, DELEGATION_COMMAND, DELEGATION_EXPIRATION, DELEGATION_ISSUER,
    DELEGATION_NOT_BEFORE, DELEGATION_SUBJECT, Delegations,
};
use crate::repository::archive::erased;
use crate::{Blob, Branch, RemoteSite, Select};

/// Maximum chain depth, matching
/// [`CertificateStore::MAX_DEPTH`](dialog_capability::access::CertificateStore::MAX_DEPTH).
const MAX_DEPTH: usize = 10;

impl<'a> Delegations<'a> {
    /// The delegations retained here that `issuer` signed, each as its
    /// own chain: what an account delegated, to re-issue or retract when
    /// its key is rotated.
    pub fn issued_by(self, issuer: Did) -> IssuedBy<'a> {
        IssuedBy {
            branch: self.branch,
            issuer,
        }
    }

    /// The retained delegations issued to `audience`: the grants it holds.
    pub fn issued_to(self, audience: Did) -> IssuedTo<'a> {
        IssuedTo {
            branch: self.branch,
            audience,
        }
    }

    /// The retained certificate with this CID, if any: the one a remote's
    /// refusal names, found again here so it can be retracted.
    pub fn retained(self, certificate: Cid) -> Retained<'a> {
        Retained {
            branch: self.branch,
            certificate,
        }
    }
}

/// The delegations a principal signed. Created by
/// [`Delegations::issued_by`].
pub struct IssuedBy<'a> {
    branch: &'a Branch,
    issuer: Did,
}

impl IssuedBy<'_> {
    /// Read them: each certificate whose issuer fact names the issuer, its
    /// envelope read back and checked to be the issuer's. An envelope that
    /// is unavailable or disagrees with its facts is skipped.
    pub async fn perform<Env>(self, env: &Env) -> Result<Vec<UcanDelegation>, AuthorizeError>
    where
        Env: Provider<Get>
            + Provider<Put>
            + Provider<Resolve>
            + Provider<BlobRead>
            + Provider<BlobImport>
            + Provider<ArchiveLoad>
            + Provider<nodes::Write<CorpusNode>>
            + ConditionalSync
            + Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + ConditionalSync
            + Provider<BlobLoad>
            + Provider<Fork<RemoteSite, Resolve>>
            + Provider<Fork<RemoteSite, BlobRead>>
            + dialog_common::Holds
            + ConditionalSync
            + 'static,
    {
        Ok(
            certificates(self.branch, DELEGATION_ISSUER, Some(&self.issuer), env)
                .await?
                .into_iter()
                .filter(|certificate| certificate.issuer() == &self.issuer)
                .map(|certificate| UcanDelegation::new(DelegationChain::new(certificate.0)))
                .collect(),
        )
    }
}

/// The delegations a principal holds. Created by
/// [`Delegations::issued_to`].
pub struct IssuedTo<'a> {
    branch: &'a Branch,
    audience: Did,
}

impl IssuedTo<'_> {
    /// Read them: each certificate whose audience fact names the audience,
    /// its envelope read back and checked to be addressed to it. An
    /// envelope that is unavailable or disagrees with its facts is skipped.
    pub async fn perform<Env>(self, env: &Env) -> Result<Vec<UcanDelegation>, AuthorizeError>
    where
        Env: Provider<Get>
            + Provider<Put>
            + Provider<Resolve>
            + Provider<BlobRead>
            + Provider<BlobImport>
            + Provider<ArchiveLoad>
            + Provider<nodes::Write<CorpusNode>>
            + ConditionalSync
            + Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + ConditionalSync
            + Provider<BlobLoad>
            + Provider<Fork<RemoteSite, Resolve>>
            + Provider<Fork<RemoteSite, BlobRead>>
            + dialog_common::Holds
            + ConditionalSync
            + 'static,
    {
        Ok(
            certificates(self.branch, DELEGATION_AUDIENCE, Some(&self.audience), env)
                .await?
                .into_iter()
                .filter(|certificate| certificate.audience() == &self.audience)
                .map(|certificate| UcanDelegation::new(DelegationChain::new(certificate.0)))
                .collect(),
        )
    }
}

/// A lookup of one retained certificate by its CID. Created by
/// [`Delegations::retained`].
pub struct Retained<'a> {
    branch: &'a Branch,
    certificate: Cid,
}

impl Retained<'_> {
    /// Read it: the CID is a digest of the envelope, which no fact
    /// carries, so every retained certificate is a candidate and their
    /// envelopes are read back until one has the CID. `None` when none
    /// does, including when it was retained once and has been retracted.
    pub async fn perform<Env>(self, env: &Env) -> Result<Option<UcanCertificate>, AuthorizeError>
    where
        Env: Provider<Get>
            + Provider<Put>
            + Provider<Resolve>
            + Provider<BlobRead>
            + Provider<BlobImport>
            + Provider<ArchiveLoad>
            + Provider<nodes::Write<CorpusNode>>
            + ConditionalSync
            + Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + ConditionalSync
            + Provider<BlobLoad>
            + Provider<Fork<RemoteSite, Resolve>>
            + Provider<Fork<RemoteSite, BlobRead>>
            + dialog_common::Holds
            + ConditionalSync
            + 'static,
    {
        Ok(certificates(self.branch, DELEGATION_ISSUER, None, env)
            .await?
            .into_iter()
            .find(|certificate| certificate.0.to_cid() == self.certificate))
    }
}

/// The retained certificates whose `attribute` fact names `did`, or every
/// retained certificate carrying the attribute when no `did` is given,
/// their envelopes read back. An envelope that is unavailable or
/// undecodable is skipped; the caller checks it against the fact it was
/// found by.
async fn certificates<Env>(
    branch: &Branch,
    attribute: &str,
    did: Option<&Did>,
    env: &Env,
) -> Result<Vec<UcanCertificate>, AuthorizeError>
where
    Env: Provider<Get>
        + Provider<Put>
        + Provider<Resolve>
        + Provider<BlobRead>
        + Provider<BlobImport>
        + Provider<ArchiveLoad>
        + Provider<nodes::Write<CorpusNode>>
        + ConditionalSync
        + Provider<nodes::Read<CorpusNode>>
        + Provider<nodes::Preload<CorpusNode>>
        + ConditionalSync
        + Provider<BlobLoad>
        + Provider<Fork<RemoteSite, Resolve>>
        + Provider<Fork<RemoteSite, BlobRead>>
        + dialog_common::Holds
        + ConditionalSync
        + 'static,
{
    if branch.revision().is_none() {
        return Ok(Vec::new());
    }
    let store = erased(env);
    let attribute = attribute
        .parse()
        .map_err(|error| malformed("delegation attribute", error))?;
    let selector = match did {
        Some(did) => Selector::new()
            .the(attribute)
            .is(Value::String(did.to_string())),
        None => Selector::new().the(attribute),
    };
    let facts = Select::new(branch, selector)
        .execute(store)
        .await
        .map_err(|error| malformed("delegation read failed", error))?;
    futures_util::pin_mut!(facts);
    let mut entities = Vec::new();
    while let Some(item) = facts.next().await {
        let fact: Fact = item
            .and_then(|view| view.to_owned())
            .map_err(|error| malformed("delegation fact undecodable", error))?;
        entities.push(fact.of);
    }

    let mut found = Vec::new();
    for entity in entities {
        let Ok(mut reader) = Blob::from(entity).read(branch.into()).perform(env).await else {
            continue;
        };
        let mut bytes = Vec::new();
        let mut readable = true;
        loop {
            match reader.next().await {
                Ok(Some(chunk)) => bytes.extend(chunk),
                Ok(None) => break,
                Err(_) => {
                    readable = false;
                    break;
                }
            }
        }
        if !readable {
            continue;
        }
        let Ok(certificate) = UcanCertificate::decode(&bytes) else {
            continue;
        };
        found.push(certificate);
    }
    Ok(found)
}

impl<'a> Delegations<'a> {
    /// Search the retained delegations for a chain proving `principal` may
    /// access `access`, mirroring the certificate store's
    /// [`prove`](dialog_capability::access::CertificateStore::prove)
    /// semantics over the branch's `dialog.ucan/*` facts.
    pub fn prove(self, principal: Did, access: Scope) -> ProveDelegation<'a> {
        ProveDelegation {
            branch: self.branch,
            principal,
            access,
            duration: TimeRange::unbounded(),
        }
    }
}

/// A chain search over retained delegations. Created by
/// [`Delegations::prove`].
pub struct ProveDelegation<'a> {
    branch: &'a Branch,
    principal: Did,
    access: Scope,
    duration: TimeRange,
}

/// A delegation considered by the walk, read entirely from its facts; the
/// envelope is untouched until admission.
struct Candidate {
    entity: Entity,
    issuer: Did,
    /// The certificate's own validity window, from the fact bounds.
    range: TimeRange,
}

/// One pending hop of the walk.
struct Hop {
    audience: Did,
    chain: Vec<(UcanCertificate, TimeRange)>,
    /// Every principal already on this path, for cycle prevention.
    path: HashSet<Did>,
    depth: usize,
}

fn malformed(context: &str, error: impl Display) -> AuthorizeError {
    AuthorizeError::Malformed {
        detail: format!("{context}: {error}"),
    }
}

impl ProveDelegation<'_> {
    /// Constrain the proof to a time range the chain must cover.
    pub fn during(mut self, duration: TimeRange) -> Self {
        self.duration = duration;
        self
    }

    /// Execute the search, returning the proof chain.
    pub async fn perform<Env>(self, env: &Env) -> Result<UcanProof, AuthorizeError>
    where
        Env: Provider<Get>
            + Provider<Put>
            + Provider<Resolve>
            + Provider<BlobRead>
            + Provider<BlobImport>
            + Provider<ArchiveLoad>
            + Provider<nodes::Write<CorpusNode>>
            + ConditionalSync
            + Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + ConditionalSync
            + Provider<BlobLoad>
            + Provider<Fork<RemoteSite, Resolve>>
            + Provider<Fork<RemoteSite, BlobRead>>
            + dialog_common::Holds
            + ConditionalSync
            + 'static,
    {
        let branch = self.branch;
        let access = &self.access;

        let subject = match &access.subject {
            UcanSubject::Specific(did) => did.clone(),
            // An `Any` subject needs no proof, exactly as the
            // certificate-store walk decides it.
            UcanSubject::Any => return Ok(UcanProof::new(access.clone())),
        };
        if self.principal == subject {
            return Ok(UcanProof::new(access.clone()));
        }

        let store = erased(env);

        let mut queue: Vec<Hop> = vec![Hop {
            audience: self.principal.clone(),
            chain: Vec::new(),
            path: HashSet::from([self.principal.clone()]),
            depth: 0,
        }];

        while let Some(hop) = queue.pop() {
            if hop.depth >= MAX_DEPTH {
                continue;
            }

            // One audience-scoped scan yields the hop's candidate entities;
            // their facts filter and order them without a single decode.
            let candidates = Select::new(
                branch,
                Selector::new()
                    .the(DELEGATION_AUDIENCE.parse().expect("valid attribute"))
                    .is(Value::String(hop.audience.to_string())),
            )
            .execute(store)
            .await
            .map_err(|error| malformed("candidate scan failed", error))?;
            futures_util::pin_mut!(candidates);

            let mut deferred: Vec<Candidate> = Vec::new();
            let mut admitted_direct = None;

            while let Some(item) = candidates.next().await {
                let fact = item
                    .and_then(|view| view.to_owned())
                    .map_err(|error| malformed("candidate fact undecodable", error))?;
                let Some(candidate) = self.candidate(branch, &store, fact.of, &subject).await?
                else {
                    continue;
                };

                if candidate.issuer == subject {
                    // Direct grant: admit immediately. The first one whose
                    // envelope verifies completes the chain.
                    if let Some(admitted) = self
                        .admit(branch, env, &candidate, &hop.audience, &subject)
                        .await?
                    {
                        admitted_direct = Some(admitted);
                        break;
                    }
                } else if !hop.path.contains(&candidate.issuer) {
                    deferred.push(candidate);
                }
            }

            if let Some((certificate, range)) = admitted_direct {
                let mut chain = hop.chain;
                chain.insert(0, (certificate, range));
                let effective = chain
                    .iter()
                    .fold(TimeRange::unbounded(), |acc, (_, r)| acc.intersect(r));
                let mut proof = UcanProof::new(access.clone());
                for (certificate, _) in chain {
                    proof.push(certificate);
                }
                proof.set_duration(effective);
                return Ok(proof);
            }

            // No direct grant at this hop: admit the deferred indirect
            // candidates and queue the next hops.
            for candidate in deferred {
                let Some((certificate, range)) = self
                    .admit(branch, env, &candidate, &hop.audience, &subject)
                    .await?
                else {
                    continue;
                };
                let issuer = candidate.issuer.clone();
                let mut chain = hop.chain.clone();
                chain.insert(0, (certificate, range));
                let mut path = hop.path.clone();
                path.insert(issuer.clone());
                queue.push(Hop {
                    audience: issuer,
                    chain,
                    path,
                    depth: hop.depth + 1,
                });
            }
        }

        Err(AuthorizeError::UnprovenSubject {
            claimed: self.principal.clone(),
            authorized: subject,
        })
    }

    /// Read a candidate's slim facts and filter on them: subject match,
    /// command cover, validity window. `None` means the candidate cannot
    /// serve this claim and its envelope is never touched.
    async fn candidate<S>(
        &self,
        branch: &Branch,
        store: &S,
        entity: Entity,
        subject: &Did,
    ) -> Result<Option<Candidate>, AuthorizeError>
    where
        S: Provider<ArchiveLoad>
            + Provider<nodes::Write<CorpusNode>>
            + ConditionalSync
            + Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + ConditionalSync
            + Provider<BlobLoad>
            + dialog_common::Holds
            + ConditionalSend
            + ConditionalSync
            + Clone,
    {
        let facts = Select::new(branch, Selector::new().of(entity.clone()))
            .execute(store.clone())
            .await
            .map_err(|error| malformed("candidate read failed", error))?;
        futures_util::pin_mut!(facts);

        let mut issuer = None;
        let mut candidate_subject = None;
        let mut command = None;
        let mut not_before = None;
        let mut expiration = None;
        while let Some(item) = facts.next().await {
            let fact: Fact = item
                .and_then(|view| view.to_owned())
                .map_err(|error| malformed("candidate fact undecodable", error))?;
            match (fact.the.as_str(), fact.is) {
                (DELEGATION_ISSUER, Value::String(did)) => issuer = Some(did),
                (DELEGATION_SUBJECT, Value::String(did)) => candidate_subject = Some(did),
                (DELEGATION_COMMAND, Value::String(path)) => command = Some(path),
                (DELEGATION_NOT_BEFORE, Value::UnsignedInt(seconds)) => {
                    not_before = Some(seconds as u64)
                }
                (DELEGATION_EXPIRATION, Value::UnsignedInt(seconds)) => {
                    expiration = Some(seconds as u64)
                }
                _ => {}
            }
        }
        let (Some(issuer), Some(candidate_subject), Some(command)) =
            (issuer, candidate_subject, command)
        else {
            // Not a complete delegation record (foreign facts on a blob
            // entity, or a partially visible one): not a candidate.
            return Ok(None);
        };

        // Subject: specific match or powerline.
        if candidate_subject != subject.to_string() && candidate_subject != ANY_SUBJECT {
            return Ok(None);
        }

        // Command cover: the requested command must fall under the
        // delegated one. The envelope's authoritative verify re-checks
        // this at admission; failing here just skips the fetch.
        match Command::parse(&command) {
            Ok(delegated) if self.access.command.starts_with(&delegated) => {}
            _ => return Ok(None),
        }

        // Validity window, from the fact bounds.
        let range = TimeRange {
            not_before,
            expiration,
        };
        if !range.covers(&self.duration) {
            return Ok(None);
        }

        let issuer: Did = issuer
            .parse()
            .map_err(|_| malformed("candidate issuer is not a DID", issuer.clone()))?;

        Ok(Some(Candidate {
            entity,
            issuer,
            range,
        }))
    }

    /// Fetch and decode a candidate's envelope and run the authoritative
    /// verification (identity linkage, command cover and policy). `None`
    /// means the envelope is unavailable, undecodable, inconsistent with
    /// the facts that routed it here, or rejected a claim its facts
    /// admitted; the walk moves on to the next candidate.
    async fn admit<Env>(
        &self,
        branch: &Branch,
        env: &Env,
        candidate: &Candidate,
        audience: &Did,
        subject: &Did,
    ) -> Result<Option<(UcanCertificate, TimeRange)>, AuthorizeError>
    where
        Env: Provider<Get>
            + Provider<Put>
            + Provider<Resolve>
            + Provider<BlobRead>
            + Provider<BlobImport>
            + Provider<ArchiveLoad>
            + Provider<nodes::Write<CorpusNode>>
            + ConditionalSync
            + Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + ConditionalSync
            + Provider<BlobLoad>
            + Provider<Fork<RemoteSite, Resolve>>
            + Provider<Fork<RemoteSite, BlobRead>>
            + dialog_common::Holds
            + ConditionalSync
            + 'static,
    {
        // An unavailable or unreadable envelope skips the candidate rather
        // than aborting the walk: another candidate, or a later direct
        // grant, can still prove the claim. The certificate-store walk has
        // no such failure mode (a listed certificate's bytes are always
        // present), but a replica that pulled the facts without hydrating
        // an envelope does.
        let mut bytes = Vec::new();
        let mut reader = match Blob::from(candidate.entity.clone())
            .read(branch.into())
            .perform(env)
            .await
        {
            Ok(reader) => reader,
            Err(error) => {
                tracing::warn!(%error, "delegation envelope unavailable; skipping candidate");
                return Ok(None);
            }
        };
        loop {
            match reader.next().await {
                Ok(Some(chunk)) => bytes.extend(chunk),
                Ok(None) => break,
                Err(error) => {
                    tracing::warn!(%error, "delegation envelope unreadable; skipping candidate");
                    return Ok(None);
                }
            }
        }
        let certificate = match UcanCertificate::decode(&bytes) {
            Ok(certificate) => certificate,
            Err(error) => {
                tracing::warn!(%error, "delegation envelope undecodable; skipping candidate");
                return Ok(None);
            }
        };

        // The facts routed this envelope here, but the envelope is the
        // authority: a drifted record (any peer with push access can write
        // `dialog.ucan/*` facts the envelope does not back) must not
        // splice a broken link into the chain.
        if certificate.issuer() != &candidate.issuer
            || certificate.audience() != audience
            || certificate.subject().is_some_and(|did| did != subject)
        {
            tracing::warn!(
                entity = %candidate.entity,
                "delegation facts disagree with their envelope; skipping candidate"
            );
            return Ok(None);
        }

        // The envelope's structure agrees with the facts, but structure is
        // not authority: any peer with push access can plant a forged
        // envelope whose `iss` claims a principal it cannot sign for. Verify
        // the signature against the claimed issuer's key before admitting the
        // link, so a forgery is skipped like any other broken candidate. The
        // resolver is a local did:key parse (no network, no I/O), so this is
        // a cheap check at admission.
        if let Err(error) = certificate
            .0
            .verify_signature(&dialog_credentials::DidKeyResolver)
            .await
        {
            tracing::warn!(
                entity = %candidate.entity,
                issuer = %certificate.issuer(),
                %error,
                "delegation envelope signature does not verify; skipping candidate"
            );
            return Ok(None);
        }

        let Ok(range) = certificate.verify(&self.access) else {
            return Ok(None);
        };
        if !range.covers(&self.duration) {
            return Ok(None);
        }
        if (range.not_before, range.expiration)
            != (candidate.range.not_before, candidate.range.expiration)
        {
            // The envelope's bounds prevail (they just passed the cover
            // check); drifted fact bounds only mis-prefilter candidates.
            tracing::warn!(
                entity = %candidate.entity,
                "delegation fact bounds drifted from their envelope"
            );
        }
        Ok(Some((certificate, range)))
    }
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::*;
    use crate::RepositoryExt as _;
    use anyhow::Result;
    use dialog_capability::Subject;
    use dialog_capability::access::{CertificateStore, Delegation as _, Prove};
    use dialog_credentials::Ed25519Signer;
    use dialog_effects::storage::Location;
    use dialog_peer::Peer;
    use dialog_peer::helpers::{open_peer, test_storage, unique_name};
    use dialog_storage::provider::Volatile;
    use dialog_storage::provider::storage::VolatileSpace;
    use dialog_ucan::{Parameters, Ucan, UcanDelegation};
    use dialog_ucan_core::{DelegationBuilder, DelegationChain};
    use dialog_varsig::Principal as _;

    /// Both stores, populated identically: every scenario proves against
    /// the legacy certificate store AND the tree-backed walk, and the two
    /// must agree.
    struct Harness {
        branch: crate::Branch,
        operator: Peer<VolatileSpace, dialog_peer::Session>,
        legacy: Volatile,
    }

    impl Harness {
        async fn new(name: &str) -> Result<Self> {
            let storage = test_storage().await;
            let profile = open_peer(storage.clone(), Location::profile(unique_name(name))).await?;
            let operator = profile
                .session(b"test")
                .space(profile.state())
                .allow(Subject::any())
                .await?;
            let repo = profile
                .space(unique_name("repo"))
                .open()
                .perform(&operator)
                .await?;
            let branch = repo.branch("main").open().perform(&operator).await?;
            Ok(Self {
                branch,
                operator,
                legacy: Volatile::new(),
            })
        }

        async fn retain(&self, chain: UcanDelegation) -> Result<()> {
            CertificateStore::<Ucan>::save(&self.legacy, &chain)
                .await
                .unwrap();
            self.branch
                .delegations()
                .retain(chain)
                .perform(&self.operator)
                .await?;
            Ok(())
        }

        /// Prove against both stores and assert they agree on success and
        /// chain length; return the tree walk's verdict.
        async fn parity(
            &self,
            principal: &Did,
            scope: Scope,
            duration: TimeRange,
        ) -> Result<UcanProof, AuthorizeError> {
            let mut legacy_claim = Prove::<Ucan>::new(principal.clone(), scope.clone());
            legacy_claim.duration = duration;
            let legacy = CertificateStore::<Ucan>::prove(&self.legacy, legacy_claim).await;

            let tree = self
                .branch
                .delegations()
                .prove(principal.clone(), scope)
                .during(duration)
                .perform(&self.operator)
                .await;

            match (&legacy, &tree) {
                (Ok(expected), Ok(actual)) => assert_eq!(
                    expected.proofs().len(),
                    actual.proofs().len(),
                    "both walks must find chains of the same length"
                ),
                (Err(_), Err(_)) => {}
                (expected, actual) => panic!(
                    "walks disagree: legacy ok={} tree ok={}",
                    expected.is_ok(),
                    actual.is_ok()
                ),
            }
            tree
        }
    }

    async fn signer() -> Ed25519Signer {
        Ed25519Signer::generate().await.unwrap()
    }

    async fn delegate(
        issuer: &Ed25519Signer,
        audience: &Ed25519Signer,
        subject: UcanSubject,
    ) -> UcanDelegation {
        let delegation = DelegationBuilder::new()
            .issuer(dialog_credentials::Signer::from(issuer.clone()))
            .audience(audience)
            .subject(subject)
            .command(vec!["storage".to_string()])
            .try_build()
            .await
            .unwrap();
        UcanDelegation::new(DelegationChain::new(delegation))
    }

    fn scope(subject: &Ed25519Signer, command: &[&str]) -> Scope {
        Scope {
            subject: UcanSubject::Specific(subject.did()),
            command: Command(command.iter().map(|s| s.to_string()).collect()),
            parameters: Parameters::default(),
        }
    }

    #[dialog_common::test]
    async fn it_proves_with_direct_delegation() -> Result<()> {
        let harness = Harness::new("prove-direct").await?;
        let space = signer().await;
        let holder = signer().await;
        harness
            .retain(delegate(&space, &holder, UcanSubject::Specific(space.did())).await)
            .await?;

        let proof = harness
            .parity(
                &holder.did(),
                scope(&space, &["storage"]),
                TimeRange::unbounded(),
            )
            .await;
        assert_eq!(proof.expect("direct grant proves").proofs().len(), 1);
        Ok(())
    }

    #[dialog_common::test]
    async fn it_proves_with_powerline_delegation() -> Result<()> {
        let harness = Harness::new("prove-powerline").await?;
        let space = signer().await;
        let holder = signer().await;
        harness
            .retain(delegate(&space, &holder, UcanSubject::Any).await)
            .await?;

        let proof = harness
            .parity(
                &holder.did(),
                scope(&space, &["storage"]),
                TimeRange::unbounded(),
            )
            .await;
        assert!(proof.is_ok(), "powerline proves: {:?}", proof.err());
        Ok(())
    }

    #[dialog_common::test]
    async fn it_fails_without_delegation() -> Result<()> {
        let harness = Harness::new("prove-none").await?;
        let space = signer().await;
        let holder = signer().await;

        let proof = harness
            .parity(
                &holder.did(),
                scope(&space, &["storage"]),
                TimeRange::unbounded(),
            )
            .await;
        assert!(matches!(proof, Err(AuthorizeError::UnprovenSubject { .. })));
        Ok(())
    }

    #[dialog_common::test]
    async fn it_fails_for_wrong_audience() -> Result<()> {
        let harness = Harness::new("prove-wrong-aud").await?;
        let space = signer().await;
        let holder = signer().await;
        let stranger = signer().await;
        harness
            .retain(delegate(&space, &holder, UcanSubject::Specific(space.did())).await)
            .await?;

        let proof = harness
            .parity(
                &stranger.did(),
                scope(&space, &["storage"]),
                TimeRange::unbounded(),
            )
            .await;
        assert!(proof.is_err());
        Ok(())
    }

    #[dialog_common::test]
    async fn it_fails_for_wrong_subject() -> Result<()> {
        let harness = Harness::new("prove-wrong-subj").await?;
        let space = signer().await;
        let other_space = signer().await;
        let holder = signer().await;
        harness
            .retain(delegate(&space, &holder, UcanSubject::Specific(space.did())).await)
            .await?;

        let proof = harness
            .parity(
                &holder.did(),
                scope(&other_space, &["storage"]),
                TimeRange::unbounded(),
            )
            .await;
        assert!(proof.is_err());
        Ok(())
    }

    #[dialog_common::test]
    async fn it_fails_for_uncovered_command() -> Result<()> {
        let harness = Harness::new("prove-command").await?;
        let space = signer().await;
        let holder = signer().await;
        harness
            .retain(delegate(&space, &holder, UcanSubject::Specific(space.did())).await)
            .await?;

        // The delegation grants /storage; /archive is not beneath it.
        let proof = harness
            .parity(
                &holder.did(),
                scope(&space, &["archive"]),
                TimeRange::unbounded(),
            )
            .await;
        assert!(proof.is_err());
        Ok(())
    }

    #[dialog_common::test]
    async fn it_rejects_an_expired_delegation() -> Result<()> {
        use dialog_common::time;
        use dialog_ucan_core::time::timestamp::Timestamp;

        let harness = Harness::new("prove-expired").await?;
        let space = signer().await;
        let holder = signer().await;

        let now = time::now()
            .duration_since(time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let past = Timestamp::try_from((now - 3600) as i128).unwrap();
        let delegation = DelegationBuilder::new()
            .issuer(dialog_credentials::Signer::from(space.clone()))
            .audience(&holder)
            .subject(UcanSubject::Specific(space.did()))
            .command(vec!["storage".to_string()])
            .expiration(past)
            .try_build()
            .await
            .unwrap();
        harness
            .retain(UcanDelegation::new(DelegationChain::new(delegation)))
            .await?;

        let proof = harness
            .parity(
                &holder.did(),
                scope(&space, &["storage"]),
                TimeRange {
                    not_before: Some(now),
                    expiration: Some(now + 60),
                },
            )
            .await;
        assert!(proof.is_err(), "an expired delegation must not prove");
        Ok(())
    }

    #[dialog_common::test]
    async fn it_proves_via_powerline_chain() -> Result<()> {
        let harness = Harness::new("prove-powerline-chain").await?;
        let space = signer().await;
        let intermediary = signer().await;
        let holder = signer().await;

        harness
            .retain(delegate(&space, &intermediary, UcanSubject::Any).await)
            .await?;
        harness
            .retain(delegate(&intermediary, &holder, UcanSubject::Specific(space.did())).await)
            .await?;

        let proof = harness
            .parity(
                &holder.did(),
                scope(&space, &["storage"]),
                TimeRange::unbounded(),
            )
            .await;
        assert_eq!(proof.expect("chain proves").proofs().len(), 2);
        Ok(())
    }

    #[dialog_common::test]
    async fn it_proves_through_powerline_middle_link() -> Result<()> {
        let harness = Harness::new("prove-mid-powerline").await?;
        let space = signer().await;
        let intermediary = signer().await;
        let holder = signer().await;

        harness
            .retain(delegate(&space, &intermediary, UcanSubject::Specific(space.did())).await)
            .await?;
        harness
            .retain(delegate(&intermediary, &holder, UcanSubject::Any).await)
            .await?;

        let proof = harness
            .parity(
                &holder.did(),
                scope(&space, &["storage"]),
                TimeRange::unbounded(),
            )
            .await;
        assert_eq!(proof.expect("chain proves").proofs().len(), 2);
        Ok(())
    }

    #[dialog_common::test]
    async fn it_proves_through_powerline_powerline_chain() -> Result<()> {
        let harness = Harness::new("prove-powerline-powerline").await?;
        let space = signer().await;
        let intermediary = signer().await;
        let holder = signer().await;

        harness
            .retain(delegate(&space, &intermediary, UcanSubject::Any).await)
            .await?;
        harness
            .retain(delegate(&intermediary, &holder, UcanSubject::Any).await)
            .await?;

        let proof = harness
            .parity(
                &holder.did(),
                scope(&space, &["storage"]),
                TimeRange::unbounded(),
            )
            .await;
        assert_eq!(proof.expect("chain proves").proofs().len(), 2);
        Ok(())
    }

    /// A retained certificate is found again by the CID a remote names,
    /// and is not found once retracted.
    #[dialog_common::test]
    async fn it_finds_a_retained_certificate_by_cid() -> Result<()> {
        let harness = Harness::new("retained-by-cid").await?;
        let space = signer().await;
        let holder = signer().await;
        let other = signer().await;
        let grant = delegate(&space, &holder, UcanSubject::Specific(space.did())).await;
        let beside = delegate(&space, &other, UcanSubject::Specific(space.did())).await;
        let unretained =
            delegate(&space, &signer().await, UcanSubject::Specific(space.did())).await;
        let cid = grant.chain().proof_cids()[0];
        harness.retain(grant.clone()).await?;
        harness.retain(beside).await?;

        let found = harness
            .branch
            .delegations()
            .retained(cid)
            .perform(&harness.operator)
            .await?;
        assert_eq!(
            found.map(|certificate| certificate.0.to_cid()),
            Some(cid),
            "the retained certificate is found by its CID"
        );
        let missing = harness
            .branch
            .delegations()
            .retained(unretained.chain().proof_cids()[0])
            .perform(&harness.operator)
            .await?;
        assert!(
            missing.is_none(),
            "a certificate never retained is not found"
        );

        harness
            .branch
            .delegations()
            .retract(grant)
            .perform(&harness.operator)
            .await?;
        let gone = harness
            .branch
            .delegations()
            .retained(cid)
            .perform(&harness.operator)
            .await?;
        assert!(gone.is_none(), "a retracted certificate is not found");
        Ok(())
    }

    #[dialog_common::test]
    async fn it_proves_self_authorization_without_certificates() -> Result<()> {
        let harness = Harness::new("prove-self").await?;
        let space = signer().await;

        let proof = harness
            .parity(
                &space.did(),
                scope(&space, &["storage"]),
                TimeRange::unbounded(),
            )
            .await;
        assert!(
            proof
                .expect("self-authorization proves")
                .proofs()
                .is_empty(),
            "self-authorization needs no chain"
        );
        Ok(())
    }

    /// A cyclic delegation graph (A grants B, B grants A, neither reaching
    /// the subject) must terminate with a denial rather than loop. The
    /// certificate-store walk survives this only through its depth bound;
    /// the tree walk's per-path visited set prunes it outright, and both
    /// must agree on the verdict.
    #[dialog_common::test]
    async fn it_terminates_on_a_cyclic_delegation_graph() -> Result<()> {
        let harness = Harness::new("prove-cycle").await?;
        let space = signer().await;
        let alpha = signer().await;
        let beta = signer().await;

        harness
            .retain(delegate(&alpha, &beta, UcanSubject::Specific(space.did())).await)
            .await?;
        harness
            .retain(delegate(&beta, &alpha, UcanSubject::Specific(space.did())).await)
            .await?;

        let proof = harness
            .parity(
                &beta.did(),
                scope(&space, &["storage"]),
                TimeRange::unbounded(),
            )
            .await;
        assert!(matches!(proof, Err(AuthorizeError::UnprovenSubject { .. })));
        Ok(())
    }

    /// Assert hand-crafted `dialog.ucan/*` facts on `entity` — the shape a
    /// peer with push access can plant without a matching envelope, since
    /// the namespace write gate holds only on the local write path.
    async fn plant_facts(
        harness: &Harness,
        entity: &Entity,
        issuer: &Did,
        audience: &Did,
        subject: &Did,
    ) -> Result<()> {
        use dialog_corpus::{Instruction, Relation};
        use futures_util::stream;

        let fact = |attribute: &str, value: &str| -> Result<Instruction> {
            Ok(Instruction::Assert(
                Fact {
                    the: Relation::try_from(attribute.to_string())?,
                    of: entity.clone(),
                    is: Value::String(value.to_string()),
                },
                dialog_corpus::Cardinality::Many,
            ))
        };
        let command = Command(vec!["storage".to_string()]).to_string();
        let instructions = vec![
            fact(DELEGATION_AUDIENCE, audience.as_ref())?,
            fact(DELEGATION_SUBJECT, subject.as_ref())?,
            fact(DELEGATION_ISSUER, issuer.as_ref())?,
            fact(DELEGATION_COMMAND, &command)?,
        ];
        harness
            .branch
            .commit(stream::iter(instructions))
            .machinery()
            .perform(&harness.operator)
            .await?;
        Ok(())
    }

    /// A retracted delegation must stop proving: retraction is the closest
    /// thing this system has to revocation.
    #[dialog_common::test]
    async fn it_stops_proving_after_a_retract() -> Result<()> {
        let harness = Harness::new("prove-retract").await?;
        let space = signer().await;
        let holder = signer().await;
        let chain = delegate(&space, &holder, UcanSubject::Specific(space.did())).await;

        harness.retain(chain.clone()).await?;
        let proven = harness
            .branch
            .delegations()
            .prove(holder.did(), scope(&space, &["storage"]))
            .perform(&harness.operator)
            .await;
        assert!(proven.is_ok(), "the grant proves before the retract");

        harness
            .branch
            .delegations()
            .retract(chain)
            .perform(&harness.operator)
            .await?;
        let verdict = harness
            .branch
            .delegations()
            .prove(holder.did(), scope(&space, &["storage"]))
            .perform(&harness.operator)
            .await;
        assert!(
            matches!(verdict, Err(AuthorizeError::UnprovenSubject { .. })),
            "a retracted delegation must stop proving: {:?}",
            verdict.err()
        );
        Ok(())
    }

    /// A single retained chain of several certificates decomposes into one
    /// candidate per certificate and proves end to end — every other test
    /// retains single-certificate chains, leaving the decomposition loop
    /// unexercised.
    #[dialog_common::test]
    async fn it_retains_and_proves_a_multi_certificate_chain() -> Result<()> {
        let harness = Harness::new("prove-chain-retain").await?;
        let space = signer().await;
        let mid = signer().await;
        let holder = signer().await;

        let root = DelegationBuilder::new()
            .issuer(dialog_credentials::Signer::from(space.clone()))
            .audience(&mid)
            .subject(UcanSubject::Specific(space.did()))
            .command(vec!["storage".to_string()])
            .try_build()
            .await
            .unwrap();
        let leaf = DelegationBuilder::new()
            .issuer(dialog_credentials::Signer::from(mid.clone()))
            .audience(&holder)
            .subject(UcanSubject::Specific(space.did()))
            .command(vec!["storage".to_string()])
            .try_build()
            .await
            .unwrap();
        let chain = UcanDelegation::new(DelegationChain::try_from(vec![root, leaf])?);

        harness.retain(chain).await?;
        let proof = harness
            .parity(
                &holder.did(),
                scope(&space, &["storage"]),
                TimeRange::unbounded(),
            )
            .await;
        assert_eq!(
            proof.expect("the decomposed chain proves").proofs().len(),
            2,
            "both certificates of the chain assemble into the proof"
        );
        Ok(())
    }

    /// Facts with no envelope bytes behind them (a replica that pulled the
    /// facts but never hydrated the blob, or a merge that split the retain
    /// commit) must be skipped, not abort the walk — and must not stop a
    /// healthy candidate from proving.
    #[dialog_common::test]
    async fn it_skips_a_candidate_whose_envelope_is_unavailable() -> Result<()> {
        let harness = Harness::new("prove-missing-envelope").await?;
        let space = signer().await;
        let holder = signer().await;

        let ghost_hash: dialog_storage::Blake3Hash = [7u8; 32];
        let ghost = Entity::from_blob(&ghost_hash)?;
        plant_facts(&harness, &ghost, &space.did(), &holder.did(), &space.did()).await?;

        let verdict = harness
            .branch
            .delegations()
            .prove(holder.did(), scope(&space, &["storage"]))
            .perform(&harness.operator)
            .await;
        assert!(
            matches!(verdict, Err(AuthorizeError::UnprovenSubject { .. })),
            "a dangling candidate is a skip, not an abort: {:?}",
            verdict.err()
        );

        harness
            .retain(delegate(&space, &holder, UcanSubject::Specific(space.did())).await)
            .await?;
        let proof = harness
            .branch
            .delegations()
            .prove(holder.did(), scope(&space, &["storage"]))
            .perform(&harness.operator)
            .await;
        assert!(
            proof.is_ok(),
            "the healthy grant proves despite the dangling candidate: {:?}",
            proof.err()
        );
        Ok(())
    }

    /// Facts that disagree with the envelope they point at — here spoofing
    /// the issuer as the subject itself, turning an unrelated certificate
    /// into an apparent direct grant — must not assemble into a proof: the
    /// envelope is the authority.
    #[dialog_common::test]
    async fn it_rejects_facts_that_disagree_with_their_envelope() -> Result<()> {
        let harness = Harness::new("prove-drifted-facts").await?;
        let space = signer().await;
        let mid = signer().await;
        let holder = signer().await;

        // A real envelope issued by `mid`, stored as a blob without retain.
        let certificate = delegate(&mid, &holder, UcanSubject::Specific(space.did()))
            .await
            .certificates()
            .remove(0);
        let bytes: Vec<u8> = certificate
            .encode()
            .map_err(|error| anyhow::anyhow!("{error}"))?;
        let mut sink = harness
            .branch
            .archive()
            .blob()
            .write()
            .perform(&harness.operator)
            .await?;
        sink.write_all(&bytes).await?;
        let hash = sink.finish().await?;
        let index_hash: dialog_storage::Blake3Hash = *hash.as_bytes();
        let entity = Entity::from_blob(&index_hash)?;

        // Facts claiming `space` itself issued it: an apparent direct grant.
        plant_facts(&harness, &entity, &space.did(), &holder.did(), &space.did()).await?;

        let verdict = harness
            .branch
            .delegations()
            .prove(holder.did(), scope(&space, &["storage"]))
            .perform(&harness.operator)
            .await;
        assert!(
            matches!(verdict, Err(AuthorizeError::UnprovenSubject { .. })),
            "spoofed facts must not assemble a proof from a mismatched envelope: {:?}",
            verdict.err()
        );
        Ok(())
    }

    /// Plant a forged delegation whose `iss` claims `claimed_issuer` but is
    /// signed by `actual_signer` (who cannot sign as `claimed_issuer`), with
    /// facts that AGREE with the envelope so the fact/envelope consistency
    /// guard passes. This is exactly what a peer with push access can write:
    /// a self-consistent envelope + facts whose only defect is the signature.
    async fn plant_forged(
        harness: &Harness,
        claimed_issuer: &Ed25519Signer,
        audience: &Ed25519Signer,
        subject: &Ed25519Signer,
        actual_signer: &Ed25519Signer,
    ) -> Result<()> {
        let forged = dialog_ucan_core::Delegation::forge(
            claimed_issuer.did(),
            audience.did(),
            UcanSubject::Specific(subject.did()),
            Command(vec!["storage".to_string()]),
            &dialog_credentials::Signer::from(actual_signer.clone()),
        )
        .await
        .expect("forge a delegation");
        let certificate = UcanCertificate(forged);

        let bytes: Vec<u8> = certificate
            .encode()
            .map_err(|error| anyhow::anyhow!("{error}"))?;
        let mut sink = harness
            .branch
            .archive()
            .blob()
            .write()
            .perform(&harness.operator)
            .await?;
        sink.write_all(&bytes).await?;
        let hash = sink.finish().await?;
        let index_hash: dialog_storage::Blake3Hash = *hash.as_bytes();
        let entity = Entity::from_blob(&index_hash)?;

        // Facts that AGREE with the forged envelope, so it passes the
        // fact/envelope consistency guard and only the signature is wrong.
        plant_facts(
            harness,
            &entity,
            &claimed_issuer.did(),
            &audience.did(),
            &subject.did(),
        )
        .await?;
        Ok(())
    }

    /// TEST A -- forged-only fails: the only delegation covering the request
    /// carries a forged signature (iss claims the subject but is signed by an
    /// attacker), with facts that AGREE with the envelope (passing the
    /// consistency guard) and a command cover that satisfies `verify`. The
    /// prover must skip the forged candidate and, finding no other authority,
    /// return unproven. This is the primary hole: any peer with push access
    /// can plant such an envelope + facts, and the signature check is the
    /// only thing standing between it and a spliced proof.
    #[dialog_common::test]
    async fn it_rejects_a_forged_delegation_signature() -> Result<()> {
        let harness = Harness::new("prove-forged-signature").await?;
        let space = signer().await;
        let holder = signer().await;
        let attacker = signer().await;

        // Forged direct grant: iss = space (the subject), signed by attacker.
        plant_forged(&harness, &space, &holder, &space, &attacker).await?;

        let verdict = harness
            .branch
            .delegations()
            .prove(holder.did(), scope(&space, &["storage"]))
            .perform(&harness.operator)
            .await;
        assert!(
            matches!(verdict, Err(AuthorizeError::UnprovenSubject { .. })),
            "a forged envelope signature must not assemble a proof: {:?}",
            verdict.err()
        );
        Ok(())
    }

    /// TEST B -- a valid delegation heals it: the same forged delegation is
    /// present, but a SECOND, properly-signed delegation also authorizes the
    /// request. The prover must skip the forged candidate and prove via the
    /// valid one. This pins the crucial semantic: a bad-signature candidate
    /// is SKIPPED, not a hard error, so a malicious peer injecting a forged
    /// fact cannot deny service to an otherwise-provable request.
    #[dialog_common::test]
    async fn it_proves_via_a_valid_delegation_despite_a_forged_one() -> Result<()> {
        let harness = Harness::new("prove-forged-plus-valid").await?;
        let space = signer().await;
        let holder = signer().await;
        let attacker = signer().await;

        // The forged direct grant from `space` to `holder`, still present.
        plant_forged(&harness, &space, &holder, &space, &attacker).await?;

        // A genuine direct grant from `space` to `holder`, properly signed.
        harness
            .retain(delegate(&space, &holder, UcanSubject::Specific(space.did())).await)
            .await?;

        let verdict = harness
            .branch
            .delegations()
            .prove(holder.did(), scope(&space, &["storage"]))
            .perform(&harness.operator)
            .await;
        assert!(
            verdict.is_ok(),
            "a forged candidate must be skipped, not poison an otherwise-provable request: {:?}",
            verdict.err()
        );
        assert_eq!(
            verdict.expect("valid delegation proves").proofs().len(),
            1,
            "the proof is assembled from the valid delegation alone"
        );
        Ok(())
    }

    /// Put `fact` in the tree of `harness`'s head with a value too large for
    /// its key, the block that would hold the value stored nowhere.
    async fn hole(harness: &Harness, fact: &Fact, later: bool) -> Result<()> {
        use dialog_corpus::{ArchiveDelta, AttributeKey, Datum, EntityKey, State, ValueKey};
        let (branch, session) = (&harness.branch, &harness.operator);
        let store = erased(session);
        let mut head = branch.revision().expect("a head");
        let tree = crate::Index::at(
            branch.subject(),
            dialog_common::Blake3Hash::from(*head.tree.hash()),
        );
        let manifest = tree.manifest(&store).await?;
        let mut datum = Datum::for_fact(fact);
        let mut version = head.version();
        if later {
            version = dialog_corpus::history::Version::new(version.origin, version.edition.successor());
        }
        datum.absorb_versions([&version]);
        let mut edited = tree.edit();
        for key in [
            EntityKey::from_fact(fact, &manifest).into_key(),
            AttributeKey::from_fact(fact, &manifest).into_key(),
            ValueKey::from_fact(fact, &manifest).into_key(),
        ] {
            // `QZ` stands for two bytes that are no text.
            let mut bytes = key.as_ref().to_vec();
            if let Some(at) = bytes.windows(2).position(|w| w == b"QZ") { bytes[at..at + 2].copy_from_slice(b"\xff\xfe"); }
            let key = dialog_corpus::Key::from(bytes);
            edited = edited.insert(key, State::Added(datum.clone()), &store).await?;
        }
        let mut delta = ArchiveDelta::zero();
        let edited = edited.persist(delta.nodes())?;
        crate::repository::archive::persist(&branch.subject(), &mut delta, session).await?;
        head.tree = crate::TreeReference::from(*edited.root().as_bytes());
        head.signature = dialog_effects::authority::Attest::new(head.payload())
            .perform(session)
            .await?;
        branch.reset(head).perform_unchecked(session).await?;
        Ok(())
    }

    /// What the walk says beside a value that is held nowhere. It prints and
    /// asserts nothing.
    #[tokio::test]
    async fn zz_holes() -> Result<()> {
        let large = || Value::String("x".repeat(20_000));
        for (what, the, second) in [
            ("no hole, one grant", None, false),
            ("another attribute of the grant's entity, one grant", Some("note/body"), false),
            ("another attribute of the grant's entity, a second grant", Some("note/body"), true),
            ("the grant's issuer beside the true one, one grant", Some(DELEGATION_ISSUER), false),
            ("the grant's expiration, a second grant", Some(DELEGATION_EXPIRATION), true),
        ] {
            let harness = Harness::new("holes").await?;
            let (space, holder) = (signer().await, signer().await);
            harness
                .retain(delegate(&space, &holder, UcanSubject::Specific(space.did())).await)
                .await?;
            let grants = harness.branch.claims()
                .select(Selector::new().the(DELEGATION_AUDIENCE.parse()?))
                .to_owned().perform(&harness.operator).await?;
            futures_util::pin_mut!(grants);
            let entity = grants.next().await.expect("the grant")?.of;
            if second {
                harness.retain(delegate(&space, &holder, UcanSubject::Any).await).await?;
            }
            if let Some(the) = the {
                hole(&harness, &Fact { the: the.parse()?, of: entity, is: large() }, false).await?;
            }
            let said = harness.branch.delegations()
                .prove(holder.did(), scope(&space, &["storage"]))
                .perform(&harness.operator).await;
            println!("ZH {what}: {}", match said { Ok(proof) => format!("proves, {} links", proof.proofs().len()), Err(e) => format!("{e:?}").chars().take(230).collect() });
        }
        // One cell of a one-valued relation: an older value that reads, and a
        // later one that is held nowhere.
        let harness = Harness::new("holes").await?;
        let cell = |is| Fact { the: "member/role".parse().unwrap(), of: "member:a".parse().unwrap(), is };
        let sound = dialog_corpus::Instruction::Assert(cell(Value::String("admin".into())), dialog_corpus::Cardinality::One);
        let other = Fact { the: "member/role".parse()?, of: "member:b".parse()?, is: Value::String("guest".into()) };
        let other = dialog_corpus::Instruction::Assert(other, dialog_corpus::Cardinality::One);
        harness.branch.commit(futures_util::stream::iter([sound, other])).perform(&harness.operator).await?;
        hole(&harness, &cell(large()), true).await?;
        for (what, of) in [("the cell with the hole", Some("member:a")), ("another cell", Some("member:b")), ("the relation", None)] {
            let selector = Selector::new().the("member/role".parse()?);
            let selector = match of { Some(of) => selector.of(of.parse()?), None => selector };
            let rows = harness.branch.claims().select(selector).to_owned().perform(&harness.operator).await?;
            futures_util::pin_mut!(rows);
            let mut said = vec![];
            while let Some(row) = rows.next().await {
                said.push(match row { Ok(fact) => format!("{} {}", fact.of, format!("{:?}", fact.is).chars().take(20).collect::<String>()), Err(e) => format!("error {e}") });
            }
            println!("ZH select of {what}: {said:?}");
        }
        Ok(())
    }

    /// What the walk says beside a delegation record that a plain commit
    /// wrote, its facts readable and no envelope behind it.
    #[tokio::test]
    async fn zz_planted() -> Result<()> {
        for (what, issuer, subject_of, command) in [
            ("nothing", None, true, "/"),
            ("an issuer that is no DID", Some("nobody"), true, "/"),
            ("an issuer that is a DID, no envelope", Some("did:key:z6MkffDZCkCTWreg8868fG1FGFogcJj5X6PY93pPcWDn9bob"), true, "/"),
            ("an issuer that is no DID, any subject", Some("nobody"), false, "/"),
            ("text that is not UTF-8 on the true grant", Some("QZ"), true, "/"),
            ("an issuer that is no DID, another command", Some("nobody"), true, "/other"),
        ] {
            for second in [false, true] {
                let mut said = std::collections::BTreeMap::<String, usize>::new();
                for _ in 0..20 {
                    let harness = Harness::new("planted").await?;
                    let (space, holder) = (signer().await, signer().await);
                    harness.retain(delegate(&space, &holder, UcanSubject::Specific(space.did())).await).await?;
                    if second { harness.retain(delegate(&space, &holder, UcanSubject::Any).await).await?; }
                    if let Some(issuer) = issuer {
                        let entity = dialog_artifacts_entity(&space.did().to_string());
                        if issuer == "QZ" {
                            let grants = harness.branch.claims().select(Selector::new().the(DELEGATION_AUDIENCE.parse()?)).to_owned().perform(&harness.operator).await?;
                            futures_util::pin_mut!(grants);
                            let of = grants.next().await.expect("the grant")?.of;
                            hole(&harness, &Fact { the: "note/body".parse()?, of, is: Value::String("QZ".into()) }, false).await?;
                            let proof = harness.branch.delegations().prove(holder.did(), scope(&space, &["storage"])).perform(&harness.operator).await;
                            *said.entry(match proof { Ok(_) => "proves".into(), Err(e) => format!("{e:?}").chars().take(120).collect() }).or_default() += 1;
                            continue;
                        }
                        let facts = [
                            (DELEGATION_AUDIENCE, holder.did().to_string()),
                            (DELEGATION_ISSUER, issuer.to_string()),
                            (DELEGATION_SUBJECT, if subject_of { space.did().to_string() } else { ANY_SUBJECT.to_string() }),
                            (DELEGATION_COMMAND, command.to_string()),
                        ];
                        for (the, is) in facts {
                            hole(&harness, &Fact { the: the.parse()?, of: entity.clone(), is: Value::String(is) }, false).await?;
                        }
                    }
                    let proof = harness.branch.delegations().prove(holder.did(), scope(&space, &["storage"])).perform(&harness.operator).await;
                    *said.entry(match proof { Ok(_) => "proves".into(), Err(e) => format!("{e:?}").chars().take(120).collect() }).or_default() += 1;
                }
                println!("ZP {what}, {} grants: {said:?}", if second { 2 } else { 1 });
            }
        }
        Ok(())
    }

    fn dialog_artifacts_entity(of: &str) -> dialog_corpus::Entity {
        format!("asset:{}", dialog_common::Blake3Hash::hash(of.as_bytes()).to_string().trim_start_matches("blake3#")).parse().unwrap()
    }
}
