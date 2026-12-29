//! A peer points a layer at a revision that claims to have seen commits which
//! do not exist (#2408), as #1890 has it for the head of a branch.
//!
//! `c` lies, and `a` takes the layer from it. When `b` writes the commits that
//! were claimed, everybody must read them.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeMap;

use dialog_corpus::history::RECORD_SIGNING_DOMAIN;
use dialog_corpus::{Datum, Key, State, fact_index_keys};
use dialog_effects::authority::Attest;
use ipld_core::ipld::Ipld;

use super::*;

/// One course of events: how many notes the peer that lies writes, how many of
/// `b`'s commits it claims to have seen beyond those made, and how many `b`
/// makes meanwhile.
#[derive(Clone, Copy, Debug)]
struct Course {
    ahead: usize,
    claims: u64,
    written: usize,
    /// Whether `a` writes too, before it reads `b`'s commits.
    writes: bool,
}

/// Point `replica`'s layer at the revision it stands at, in a tree that has
/// `insert` and lacks `delete`, as a peer can.
async fn replant<S: PeerSpace>(
    replica: &Replica,
    operator: &Peer<S, Session>,
    insert: Vec<(Key, State<Datum>)>,
    delete: Vec<Key>,
) -> Result<()> {
    let layer = notes();
    let stood = replica.stack.pointed(&layer).expect("the layer stands");
    let store = crate::erased(operator);
    let subject = replica.stack.primary().subject();
    let tree = Index::at(subject.clone(), NodeHash::from(*stood.tree.hash()));
    let mut edited = tree.edit();
    for key in delete {
        edited = edited.delete(&key, &store).await?;
    }
    for (key, entry) in insert {
        edited = edited.insert(key, entry, &store).await?;
    }
    let mut delta = ArchiveDelta::zero();
    let edited = edited.persist(delta.nodes())?;
    crate::persist(&subject, &mut delta, operator).await?;
    let mut planted = stood.clone();
    planted.tree = TreeReference::from(*edited.root().as_bytes());
    let mut changes = Changes::new();
    let [before, after] = [&stood, &planted].map(|revision| Pointer {
        layer: &layer,
        revision,
    });
    before.retract(&mut changes);
    after.assert(&mut changes);
    let head = replica.stack.primary().revision();
    let pointed = replica.stack.pointing(changes, head);
    pointed.perform(operator).await?;
    let stands = replica.stack.pointed(&layer).expect("the layer stands");
    assert_eq!(stands.tree, planted.tree, "it stands at the planted tree");
    Ok(())
}

/// Point `replica`'s layer at a revision that claims to have seen the writer
/// at `origin` up to `edition`.
async fn lie<S: PeerSpace>(
    replica: &Replica,
    operator: &Peer<S, Session>,
    origin: Origin,
    edition: Edition,
) -> Result<()> {
    let watermark = Watermark {
        edition,
        count: edition.value() + 1,
    };
    let entry = context_entry(&origin, &watermark);
    replant(replica, operator, vec![entry], vec![]).await
}

/// What is lost in `course`, by who does not read it.
async fn lost<S: PeerSpace>(
    course: Course,
    seed: &Seed,
    operator: &Peer<S, Session>,
    profile: &Peer<S>,
) -> Result<Vec<String>> {
    let repository = repository(seed, operator, profile).await?;
    let replicas = replicas(operator, &repository, 3).await?;
    let [a, b, c] = &replicas[..] else {
        unreachable!()
    };
    let mut expected = vec!["base".to_string()];
    b.write(operator, "base").await?;
    let base = b.stack.pointed(&notes()).expect("the layer stands");
    quiesce(&replicas, operator).await?;

    for at in 0..course.ahead {
        let id = format!("c{at}");
        c.write(operator, &id).await?;
        expected.push(id);
    }
    let edition = Edition::new(base.edition.value() + course.claims);
    lie(c, operator, base.origin(), edition).await?;
    c.deliver(operator).await?;
    a.sync(operator).await?;

    for at in 0..course.written {
        let id = format!("b{at}");
        b.write(operator, &id).await?;
        expected.push(id);
    }
    if course.writes {
        a.write(operator, "a").await?;
        expected.push("a".into());
    }
    quiesce(&replicas, operator).await?;

    let mut lost = Vec::new();
    for replica in &replicas {
        let held = replica.read(operator).await?;
        for note in &expected {
            if !held.contains(note) {
                lost.push(format!("{course:?}: {} does not read {note}", replica.name));
            }
        }
    }
    Ok(lost)
}

fn courses() -> Vec<Course> {
    let mut courses = Vec::new();
    for ahead in [2, 6] {
        for claims in [1, 2, 5, 50] {
            for written in [1, 2, 3] {
                for writes in [true, false] {
                    courses.push(Course {
                        ahead,
                        claims,
                        written,
                        writes,
                    });
                }
            }
        }
    }
    courses
}

#[dialog_common::test]
async fn it_reads_a_layers_commits_that_a_peer_claimed_before_they_were_made() -> Result<()> {
    let mut missing = Vec::new();
    for (value, course) in courses().into_iter().enumerate() {
        let seed = Seed::new(value as u64);
        let _entropy = seed.entropy();
        let (operator, profile) = seed.session_with_peer().await;
        missing.extend(lost(course, &seed, &operator, &profile).await?);
    }
    assert!(missing.is_empty(), "{} lost: {missing:#?}", missing.len());
    Ok(())
}

/// Native only: the filesystem provider is the native one; in the browser
/// `it_reads_a_layers_commits_that_a_peer_claimed_before_they_were_made` pins
/// the same courses.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_such_commits_of_a_layer_on_the_filesystem() -> Result<()> {
    let mut missing = Vec::new();
    for (value, course) in courses().into_iter().enumerate() {
        let seed = Seed::new(value as u64);
        let _entropy = seed.entropy();
        let root = tempfile::tempdir()?;
        let (operator, profile) = seeded_on_the_filesystem(&seed, root.path()).await?;
        missing.extend(lost(course, &seed, &operator, &profile).await?);
    }
    assert!(missing.is_empty(), "{} lost: {missing:#?}", missing.len());
    Ok(())
}

/// A revision of a layer that descends from a commit whose record is of a
/// later format is another release's to merge. It is set aside as a claim this
/// replica cannot read, and stays for one that can: neither what it holds nor
/// what this replica wrote is lost.
#[dialog_common::test]
async fn it_leaves_a_revision_beside_that_descends_from_a_later_format() -> Result<()> {
    let seed = Seed::new(2408);
    let _entropy = seed.entropy();
    let (operator, profile) = seed.session_with_peer().await;
    let operator = &operator;
    let repository = repository(&seed, operator, &profile).await?;
    let replicas = replicas(operator, &repository, 3).await?;
    let [a, b, c] = &replicas[..] else {
        unreachable!()
    };
    b.write(operator, "base").await?;
    let version = b
        .stack
        .pointed(&notes())
        .expect("the layer stands")
        .version();
    b.deliver(operator).await?;
    c.sync(operator).await?;
    c.write(operator, "c").await?;

    // The record of the commit, as a release with a later format signs it.
    let stood = c.stack.pointed(&notes()).expect("the layer stands");
    let store = crate::erased(operator);
    let subject = c.stack.primary().subject();
    let tree = Index::at(subject, NodeHash::from(*stood.tree.hash()));
    let manifest = tree.format_manifest(&store, &ArchiveDelta::zero()).await?;
    let history = TreeHistory::new(tree, store);
    let record = history.revision_record(&version).await?;
    let record = record.expect("c holds the record");
    let gone = record.entries(&manifest)?.entries;
    let gone = gone.into_iter().map(|(key, _)| key).collect();
    let mut fields: BTreeMap<String, Ipld> = serde_ipld_dagcbor::from_slice(&record.to_bytes()?)?;
    fields.insert("format".into(), Ipld::Integer(1));
    fields.insert("signature".into(), Ipld::Bytes(vec![]));
    let mut payload = RECORD_SIGNING_DOMAIN.to_vec();
    payload.extend(serde_ipld_dagcbor::to_vec(&fields)?);
    let signature = Attest::new(payload).perform(operator).await?;
    fields.insert("signature".into(), Ipld::Bytes(signature));
    let mut fact = record.to_fact(&version)?;
    fact.is = Value::Record(serde_ipld_dagcbor::to_vec(&fields)?);
    let (entity, attribute, _) = fact_index_keys(&fact, &manifest);
    let mut datum = Datum::for_fact(&fact);
    datum.version = Some(version);
    let added = State::Added(datum);
    let planted = vec![(entity, added.clone()), (attribute, added)];
    replant(c, operator, planted, gone).await?;
    let theirs = c.stack.pointed(&notes()).expect("the layer stands");
    c.deliver(operator).await?;

    for id in ["a1", "a2", "a3", "a4"] {
        a.write(operator, id).await?;
    }
    for _ in 0..2 {
        a.stack
            .primary()
            .pull_from(&c.mail)
            .perform(operator)
            .await?;
        a.sync(operator).await?;
        let claims = claims_of(a, operator).await?;
        assert!(
            claims.iter().any(|claim| claim.tree == theirs.tree),
            "what c wrote stays: {claims:?}"
        );
        assert_eq!(a.read(operator).await?, ["a1", "a2", "a3", "a4"]);
        assert!(!reports(&a.stack).is_empty(), "it is reported");
    }
    Ok(())
}
