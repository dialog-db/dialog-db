//! A fact that the walk of delegations cannot use costs the delegation it
//! stands on, and no other.
//!
//! A peer writes these facts, so they are put into the tree here, past the
//! commit that refuses them.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeSet;
use std::future::Future;

use anyhow::{Context as _, Result, ensure};
use dialog_capability::Did;
use dialog_capability::access::{AuthorizeError, Proof as _, TimeRange};
use dialog_common::{Blake3Hash as NodeHash, time};
use dialog_corpus::{
    ArchiveDelta, AttributeKey, Datum, Entity, EntityKey, Fact, Key, Selector, State, Value,
    ValueKey,
};
use dialog_credentials::{Credential, Ed25519Signer, Signer};
use dialog_effects::authority::Attest;
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{test_session_with_peer, unique_name};
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_remote_fs::FsAddress;
use dialog_storage::provider::FileSystem;
use dialog_storage::resource::Resource as _;
use dialog_ucan::{Parameters, Scope, UcanDelegation, UcanProof};
use dialog_ucan_core::command::Command;
use dialog_ucan_core::subject::Subject;
use dialog_ucan_core::time::timestamp::Timestamp;
use dialog_ucan_core::{DelegationBuilder, DelegationChain};
use dialog_varsig::Principal as _;
use futures_util::TryStreamExt as _;
use ipld_core::cid::Cid;

use super::*;
#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{Counting, Order, connect};
use crate::repository::archive::persist;
use crate::{Download, RepositoryExt as _, Resolved, Route, SiteAddress, Tracking, TreeReference};

/// Stands in a fact for bytes that are no text.
const NO_TEXT: &str = "QZQZQZQZ";

/// What a peer wrote beside the sound grants.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Bad {
    /// A delegation of the space whose issuer is no DID.
    NoDid,
    /// The same, of any subject.
    NoDidAnySubject,
    /// A delegation whose issuer is held nowhere.
    IssuerGone,
    /// A delegation on an entity that does not read.
    NoEntity,
    /// On a sound grant: a note that is no text.
    NoteNoText,
    /// On a sound grant: a note that is held nowhere.
    NoteGone,
    /// On a sound grant: an expiration that is held nowhere.
    BoundGone,
}

impl Bad {
    const RECORDS: [Bad; 4] = [
        Bad::NoDid,
        Bad::NoDidAnySubject,
        Bad::IssuerGone,
        Bad::NoEntity,
    ];
    const ON_A_GRANT: [Bad; 3] = [Bad::NoteNoText, Bad::NoteGone, Bad::BoundGone];

    /// The facts, on `of`, of a delegation to `audience` for `space`.
    fn facts(self, of: &Entity, space: &Did, audience: &Did) -> Result<Vec<Fact>> {
        let gone = || Value::String("x".repeat(20_000));
        let text = |text: &str| Value::String(text.into());
        let record = |issuer: Value, subject: &str| {
            vec![
                (DELEGATION_AUDIENCE, text(audience.as_ref())),
                (DELEGATION_ISSUER, issuer),
                (DELEGATION_SUBJECT, text(subject)),
                (DELEGATION_COMMAND, text("/")),
            ]
        };
        let facts = match self {
            Bad::NoDid | Bad::NoEntity => record(text("nobody"), space.as_ref()),
            Bad::NoDidAnySubject => record(text("nobody"), ANY_SUBJECT),
            Bad::IssuerGone => record(gone(), space.as_ref()),
            Bad::NoteNoText => vec![("note/body", text(NO_TEXT))],
            Bad::NoteGone => vec![("note/body", gone())],
            Bad::BoundGone => vec![(DELEGATION_EXPIRATION, gone())],
        };
        let facts = facts.into_iter().map(|(the, is)| {
            Ok(Fact {
                the: the.parse()?,
                of: of.clone(),
                is,
            })
        });
        facts.collect()
    }
}

/// Put `facts` into the tree of `branch`'s head and sign the head anew: what
/// a writer that is not this release can do. A value too large for its key is
/// stored nowhere.
async fn plant<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    facts: &[Fact],
) -> Result<()> {
    let store = erased(session);
    let mut head = branch.revision().context("a head")?;
    let tree = Index::at(branch.subject(), NodeHash::from(*head.tree.hash()));
    let manifest = tree.manifest(&store).await?;
    let mut edited = tree.edit();
    for fact in facts {
        let mut datum = Datum::for_fact(fact);
        datum.absorb_versions([&head.version()]);
        for key in [
            EntityKey::from_fact(fact, &manifest).into_key(),
            AttributeKey::from_fact(fact, &manifest).into_key(),
            ValueKey::from_fact(fact, &manifest).into_key(),
        ] {
            let mut bytes = key.as_ref().to_vec();
            let marker = NO_TEXT.as_bytes();
            if let Some(at) = bytes.windows(marker.len()).position(|part| part == marker) {
                bytes[at..at + marker.len()].fill(0xff);
            }
            edited = edited
                .insert(Key::from(bytes), State::Added(datum.clone()), &store)
                .await?;
        }
    }
    let mut delta = ArchiveDelta::zero();
    let edited = edited.persist(delta.nodes())?;
    persist(&branch.subject(), &mut delta, session).await?;
    head.tree = TreeReference::from(*edited.root().as_bytes());
    head.signature = Attest::new(head.payload()).perform(session).await?;
    branch.reset(head).perform_unchecked(session).await?;
    Ok(())
}

/// A grant of `issuer`'s to `audience`, on what `subject` says.
async fn grant(
    issuer: &Ed25519Signer,
    audience: &Ed25519Signer,
    subject: Subject,
    expiration: Option<u64>,
) -> Result<UcanDelegation> {
    let builder = DelegationBuilder::new()
        .issuer(Signer::from(issuer.clone()))
        .audience(audience)
        .subject(subject)
        .command(vec!["storage".to_string()]);
    let delegation = match expiration {
        Some(at) => {
            let at = Timestamp::try_from(at as i128)?;
            builder.expiration(at).try_build().await?
        }
        None => builder.try_build().await?,
    };
    Ok(UcanDelegation::new(DelegationChain::new(delegation)))
}

/// Retain `grant`, and the entity its facts stand on.
async fn retain<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    grant: &UcanDelegation,
) -> Result<Entity> {
    let retained = branch.delegations().retain(grant.clone());
    let entities = retained.perform(session).await?;
    entities.into_iter().next().context("the grant's entity")
}

fn cid(grant: &UcanDelegation) -> Cid {
    grant.chain().proof_cids()[0]
}

fn storage(space: &Did) -> Scope {
    Scope {
        subject: Subject::Specific(space.clone()),
        command: Command(vec!["storage".to_string()]),
        parameters: Parameters::default(),
    }
}

fn now() -> Result<u64> {
    let now = time::now().duration_since(time::UNIX_EPOCH);
    Ok(now.context("a time")?.as_secs())
}

/// What the walk says of `holder`'s claim on `space`, for the next minute.
async fn prove<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    space: &Did,
    holder: &Did,
) -> Result<Result<UcanProof, AuthorizeError>> {
    let during = TimeRange {
        not_before: Some(now()?),
        expiration: Some(now()? + 60),
    };
    let walk = branch
        .delegations()
        .prove(holder.clone(), storage(space))
        .during(during);
    Ok(walk.perform(session).await)
}

fn certificates(proof: &UcanProof) -> Vec<Cid> {
    let certificates = proof.proofs().iter();
    certificates.map(|proof| proof.0.to_cid()).collect()
}

/// An entity that a walk meets before `of`, or after it.
fn beside(of: &Entity, before: bool) -> Result<Entity> {
    for at in 0..=u8::MAX {
        let entity = Entity::from_blob(&[at; 32])?;
        if (entity.as_str() < of.as_str()) == before {
            return Ok(entity);
        }
    }
    anyhow::bail!("no entity beside {of}")
}

async fn open<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<Branch> {
    let repository = peer
        .space(unique_name("unread-delegation"))
        .open()
        .perform(session)
        .await?;
    Ok(repository.branch("main").open().perform(session).await?)
}

/// Each bad record beside a sound grant, met before it and after it, and then
/// alone.
async fn assert_records_cost_themselves<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    for bad in Bad::RECORDS {
        for before in [true, false] {
            let case = format!("{bad:?}, before the sound grant: {before}");
            let branch = open(session, peer).await?;
            let space = Ed25519Signer::generate().await?;
            let holder = Ed25519Signer::generate().await?;
            let sound = grant(&space, &holder, Subject::Specific(space.did()), None).await?;
            let entity = retain(&branch, session, &sound).await?;
            let of = match bad {
                // `0` and `z` stand before and after any hash in the order.
                Bad::NoEntity if before => format!("asset:0{NO_TEXT}").parse()?,
                Bad::NoEntity => format!("asset:z{NO_TEXT}").parse()?,
                _ => beside(&entity, before)?,
            };
            let facts = bad.facts(&of, &space.did(), &holder.did())?;
            plant(&branch, session, &facts).await?;

            let proof = prove(&branch, session, &space.did(), &holder.did()).await?;
            let proof = proof.with_context(|| case.clone())?;
            assert_eq!(certificates(&proof), [cid(&sound)], "{case}");

            let held = branch.delegations().issued_to(holder.did());
            let held = held.perform(session).await.with_context(|| case.clone())?;
            assert_eq!(held.iter().map(cid).collect::<Vec<_>>(), [cid(&sound)]);
            let signed = branch.delegations().issued_by(space.did());
            let signed = signed
                .perform(session)
                .await
                .with_context(|| case.clone())?;
            assert_eq!(signed.iter().map(cid).collect::<Vec<_>>(), [cid(&sound)]);
            let found = branch.delegations().retained(cid(&sound));
            let found = found.perform(session).await.with_context(|| case.clone())?;
            assert!(found.is_some(), "{case}: the grant is found by its CID");

            branch.delegations().retract(sound).perform(session).await?;
            let alone = prove(&branch, session, &space.did(), &holder.did()).await?;
            assert!(
                matches!(alone, Err(AuthorizeError::UnprovenSubject { .. })),
                "{case}: alone it proves nothing: {:?}",
                alone.err()
            );
        }
    }
    Ok(())
}

/// Each bad fact on one of two sound grants, the one met first and the one
/// met last, and then on the only one.
async fn assert_facts_cost_their_grant<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    for bad in Bad::ON_A_GRANT {
        for first in [true, false] {
            let case = format!("{bad:?}, on the grant met first: {first}");
            let branch = open(session, peer).await?;
            let space = Ed25519Signer::generate().await?;
            let holder = Ed25519Signer::generate().await?;
            let mut grants = Vec::new();
            for subject in [Subject::Specific(space.did()), Subject::Any] {
                let sound = grant(&space, &holder, subject, None).await?;
                let entity = retain(&branch, session, &sound).await?;
                grants.push((entity.to_string(), entity, sound));
            }
            grants.sort_by(|a, b| a.0.cmp(&b.0));
            if !first {
                grants.reverse();
            }
            let [(_, marred, spoiled), (_, _, sound)] = &grants[..] else {
                anyhow::bail!("two grants")
            };
            let facts = bad.facts(marred, &space.did(), &holder.did())?;
            plant(&branch, session, &facts).await?;

            let proof = prove(&branch, session, &space.did(), &holder.did()).await?;
            let proof = proof.with_context(|| case.clone())?;
            assert_eq!(certificates(&proof), [cid(sound)], "{case}");
            // The certificate itself reads, so the lists have it still.
            let held = branch.delegations().issued_to(holder.did());
            assert_eq!(held.perform(session).await?.len(), 2, "{case}");

            branch
                .delegations()
                .retract(sound.clone())
                .perform(session)
                .await?;
            let alone = prove(&branch, session, &space.did(), &holder.did()).await?;
            assert!(
                matches!(alone, Err(AuthorizeError::UnprovenSubject { .. })),
                "{case}: alone: {:?}",
                alone.err()
            );
            // It can still be retracted, and a grant without the fact serves.
            let retracted = branch.delegations().retract(spoiled.clone());
            assert_eq!(retracted.perform(session).await?.len(), 1, "{case}");
            let anew = grant(&space, &holder, Subject::Any, None).await?;
            retain(&branch, session, &anew).await?;
            let proof = prove(&branch, session, &space.did(), &holder.did()).await?;
            assert_eq!(certificates(&proof?), [cid(&anew)], "{case}");
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_skips_a_delegation_it_cannot_use() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    assert_records_cost_themselves(&session, &peer).await?;
    assert_facts_cost_their_grant(&session, &peer).await
}

/// Native only: the filesystem provider is the native one. In the browser
/// `it_skips_a_delegation_it_cannot_use` pins the same over memory.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_skips_a_delegation_it_cannot_use_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    assert_records_cost_themselves(&session, &peer).await?;
    assert_facts_cost_their_grant(&session, &peer).await
}

/// A grant that was retracted, or that is over, is not met again through a
/// fact nobody can read, wherever that stands: on the grant before it was
/// retracted, after it, or in the place of the bound that says it is over.
#[dialog_common::test]
async fn it_meets_no_retracted_or_expired_grant_again() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    for bad in Bad::ON_A_GRANT {
        for over in [Over::RetractedAfter, Over::RetractedBefore, Over::Expired] {
            let branch = open(&session, &peer).await?;
            let space = Ed25519Signer::generate().await?;
            let holder = Ed25519Signer::generate().await?;
            let ended = (over == Over::Expired).then_some(now()? - 3600);
            let sound = grant(&space, &holder, Subject::Specific(space.did()), ended).await?;
            let entity = retain(&branch, &session, &sound).await?;
            let facts = bad.facts(&entity, &space.did(), &holder.did())?;
            if over == Over::RetractedBefore {
                let retract = branch.delegations().retract(sound.clone());
                retract.perform(&session).await?;
            }
            if over == Over::Expired && bad == Bad::BoundGone {
                forget(&branch, &session, &entity, DELEGATION_EXPIRATION).await?;
            }
            plant(&branch, &session, &facts).await?;
            if over == Over::RetractedAfter {
                let retract = branch.delegations().retract(sound.clone());
                retract.perform(&session).await?;
            }
            let said = prove(&branch, &session, &space.did(), &holder.did()).await?;
            assert!(
                matches!(said, Err(AuthorizeError::UnprovenSubject { .. })),
                "{bad:?} {over:?}: {:?}",
                said.err()
            );
        }
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Over {
    RetractedAfter,
    RetractedBefore,
    Expired,
}

/// Take what `the` says of `of` out of the tree.
async fn forget<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    of: &Entity,
    the: &str,
) -> Result<()> {
    let selector = Selector::new().the(the.parse()?).of(of.clone());
    let facts = branch.claims().select(selector).to_owned();
    let facts: Vec<Fact> = facts.perform(session).await?.try_collect().await?;
    ensure!(!facts.is_empty(), "there is {the} to take out");
    let retractions = facts.into_iter().map(dialog_corpus::Instruction::Retract);
    let retractions = futures_util::stream::iter(retractions.collect::<Vec<_>>());
    let commit = branch.commit(retractions).machinery();
    commit.perform(session).await?;
    Ok(())
}

/// Where the store does not answer, nobody knows what the fact says, so the
/// walk ends with that error and does not go on as if the fact were bad.
#[dialog_common::test]
async fn it_does_not_skip_what_it_could_not_ask_for() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let branch = open(&session, &peer).await?;
    let space = Ed25519Signer::generate().await?;
    let holder = Ed25519Signer::generate().await?;
    let sound = grant(&space, &holder, Subject::Specific(space.did()), None).await?;
    let entity = retain(&branch, &session, &sound).await?;
    let facts = Bad::NoteGone.facts(&entity, &space.did(), &holder.did())?;
    plant(&branch, &session, &facts).await?;
    let lost = Tracking {
        resolved: Some(Resolved {
            at: None,
            pulls: vec![Route::Unreachable {
                target: Entity::new()?,
                reason: "offline".into(),
            }],
            pushes: vec![],
        }),
        synced: vec![],
    };
    let checkpoint = branch.tracking().checkpoint();
    checkpoint.publish(lost, &session).await?;
    let said = prove(&branch, &session, &space.did(), &holder.did()).await?;
    assert!(
        matches!(&said, Err(AuthorizeError::Malformed { detail }) if detail.contains("offline")),
        "the store's own answer: {:?}",
        said.err()
    );
    Ok(())
}

/// The next number of a sequence that is the same in every run.
struct Chance(u64);

impl Chance {
    fn below(&mut self, bound: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 11) % bound
    }
}

/// Random delegations among four principals, some of them over, some
/// retracted, some with a bad fact on them, with bad records beside: what the
/// walk proves is what it proves over the same delegations without the ones a
/// bad fact stands on, and it is proven by those.
#[dialog_common::test]
async fn it_proves_no_more_and_no_less_than_without_what_it_skips() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let mut chance = Chance(0x9e37_79b9_7f4a_7c15);
    let (mut proven, mut refused) = (0, 0);
    for round in 0..40 {
        let marred = open(&session, &peer).await?;
        let clean = open(&session, &peer).await?;
        let space = Ed25519Signer::generate().await?;
        let mut people = vec![space.clone()];
        for _ in 0..4 {
            people.push(Ed25519Signer::generate().await?);
        }
        let mut sound = BTreeSet::new();
        let mut planted = Vec::new();
        for _ in 0..8 {
            let from = chance.below(people.len() as u64) as usize;
            let to = 1 + chance.below(4) as usize;
            let subject = match chance.below(2) {
                0 => Subject::Specific(space.did()),
                _ => Subject::Any,
            };
            let ended = (chance.below(6) == 0).then_some(now()? - 3600);
            let made = grant(&people[from], &people[to], subject, ended).await?;
            let entity = retain(&marred, &session, &made).await?;
            let retracted = chance.below(6) == 0;
            if chance.below(3) == 0 {
                let bad = Bad::ON_A_GRANT[chance.below(3) as usize];
                planted.extend(bad.facts(&entity, &space.did(), &people[to].did())?);
            } else {
                retain(&clean, &session, &made).await?;
                if retracted {
                    let retract = clean.delegations().retract(made.clone());
                    retract.perform(&session).await?;
                } else {
                    sound.insert(cid(&made));
                }
            }
            if retracted {
                let retract = marred.delegations().retract(made);
                retract.perform(&session).await?;
            }
        }
        for at in 0..2u8 {
            let bad = Bad::RECORDS[chance.below(3) as usize];
            let to = people[1 + chance.below(4) as usize].did();
            let of = Entity::from_blob(&[chance.below(256) as u8 ^ at; 32])?;
            planted.extend(bad.facts(&of, &space.did(), &to)?);
        }
        plant(&marred, &session, &planted).await?;

        for person in &people[1..] {
            let with = prove(&marred, &session, &space.did(), &person.did()).await?;
            let without = prove(&clean, &session, &space.did(), &person.did()).await?;
            match (with, without) {
                (Ok(with), Ok(_)) => {
                    proven += 1;
                    let by = certificates(&with);
                    assert!(by.iter().all(|cid| sound.contains(cid)), "round {round}");
                }
                (
                    Err(AuthorizeError::UnprovenSubject { .. }),
                    Err(AuthorizeError::UnprovenSubject { .. }),
                ) => refused += 1,
                (with, without) => anyhow::bail!(
                    "round {round}: with bad facts {:?}, without {:?}",
                    with.map(|proof| certificates(&proof)),
                    without.map(|proof| certificates(&proof))
                ),
            }
        }
    }
    ensure!(proven > 20 && refused > 20, "{proven} {refused}");
    Ok(())
}

/// A proof on a replica that holds nothing of the branch yet, where nothing
/// is wrong, takes the trips of the reads it is made of and none more: for
/// each link the grants of its audience, and then what the grant says. Both
/// read one tree, as the height of a tree is not the same in every run.
async fn assert_trips<S, Make, Made>(peers: Make) -> Result<()>
where
    S: PeerSpace,
    Make: Fn() -> Made,
    Made: Future<Output = Result<(Peer<S, Session>, Peer<S>)>>,
{
    let (operator, profile) = peers().await?;
    let repository = profile
        .space(unique_name("unread-delegation"))
        .create()
        .perform(&operator)
        .await?;
    let location = Location::new(Directory::Temp, unique_name("unread-delegation"));
    let site = FileSystem::open(&location).await?;
    repository
        .did()
        .credential()
        .key("self")
        .save(Credential::Signer(repository.credential().clone()))
        .perform(&site)
        .await?;
    let address = SiteAddress::Fs(FsAddress::new(location));
    let remote = connect("origin", address.clone(), repository.did(), &operator).await?;
    let upstream = repository.branch("main").open().perform(&operator).await?;
    let served = remote.branch("main").open().perform(&operator).await?;
    upstream.set_upstream(served).perform(&operator).await?;
    let space = Ed25519Signer::generate().await?;
    let device = Ed25519Signer::generate().await?;
    let key = Ed25519Signer::generate().await?;
    let root = grant(&space, &device, Subject::Specific(space.did()), None).await?;
    let root = (device.did(), retain(&upstream, &operator, &root).await?);
    let leaf = grant(&device, &key, Subject::Any, None).await?;
    let leaf = (key.did(), retain(&upstream, &operator, &leaf).await?);
    upstream.push().perform(&operator).await?.context("push")?;

    for links in [vec![root.clone()], vec![leaf, root]] {
        let mut trips = Vec::new();
        for walks in [false, true] {
            let (session, peer) = peers().await?;
            let access = repository
                .access()
                .claim(&repository)
                .delegate(peer.did())
                .perform(&operator)
                .await?;
            peer.access().save(access).perform(&session).await?;
            let replica = peer
                .space(unique_name("replica"))
                .open()
                .perform(&session)
                .await?;
            let origin = connect("origin", address.clone(), repository.did(), &session).await?;
            let branch = replica.branch("main").open().perform(&session).await?;
            let tracked = origin.branch("main").open().perform(&session).await?;
            branch.set_upstream(tracked).perform(&session).await?;
            let pull = branch.pull(Download::MinimalRanges).perform(&session);
            pull.await?.context("the replica adopts the head")?;

            let env = Counting::new(session);
            let read = async {
                if walks {
                    let holder = links[0].0.clone();
                    let walk = branch.delegations().prove(holder, storage(&space.did()));
                    return Ok(walk.perform(&env).await?.proofs().len());
                }
                for (audience, entity) in &links {
                    let held = Selector::new()
                        .the(DELEGATION_AUDIENCE.parse()?)
                        .is(Value::String(audience.to_string()));
                    for selector in [held, Selector::new().of(entity.clone())] {
                        let facts = branch.claims().select(selector).to_owned();
                        let facts: Vec<Fact> = facts.perform(&env).await?.try_collect().await?;
                        ensure!(!facts.is_empty(), "the grant is there");
                    }
                }
                Ok(links.len())
            };
            let (read, rounds) = env.rounds(Order::Together, read).await;
            assert_eq!(read?, links.len());
            trips.push(rounds.len());
        }
        assert!(trips[0] > 0, "the replica held nothing");
        assert_eq!(trips[1], trips[0], "{} links", links.len());
    }
    Ok(())
}

#[dialog_common::test]
async fn it_proves_in_the_trips_its_reads_take() -> Result<()> {
    assert_trips(|| async { Ok(test_session_with_peer().await) }).await
}
