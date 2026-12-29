//! A peer points a layer at a revision that claims to have seen commits which
//! do not exist (#2408), as #1890 has it for the head of a branch.
//!
//! `c` lies, and `a` takes the layer from it. When `b` writes the commits that
//! were claimed, everybody must read them.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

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

/// Point `replica`'s layer at a revision that claims to have seen the writer
/// at `origin` up to `edition`.
async fn lie<S: PeerSpace>(
    replica: &Replica,
    operator: &Peer<S, Session>,
    origin: Origin,
    edition: Edition,
) -> Result<()> {
    let layer = notes();
    let stood = replica.stack.pointed(&layer).expect("the layer stands");
    let store = crate::erased(operator);
    let subject = replica.stack.primary().subject();
    let tree = Index::at(subject.clone(), NodeHash::from(*stood.tree.hash()));
    let watermark = Watermark {
        edition,
        count: edition.value() + 1,
    };
    let (key, entry) = context_entry(&origin, &watermark);
    let edited = tree.edit().insert(key, entry, &store).await?;
    let mut delta = ArchiveDelta::zero();
    let edited = edited.persist(delta.nodes())?;
    crate::persist(&subject, &mut delta, operator).await?;
    let mut lying = stood.clone();
    lying.tree = TreeReference::from(*edited.root().as_bytes());
    let mut changes = Changes::new();
    let [before, after] = [&stood, &lying].map(|revision| Pointer {
        layer: &layer,
        revision,
    });
    before.retract(&mut changes);
    after.assert(&mut changes);
    let head = replica.stack.primary().revision();
    let pointed = replica.stack.pointing(changes, head);
    pointed.perform(operator).await?;
    let stands = replica.stack.pointed(&layer).expect("the layer stands");
    assert_eq!(stands.tree, lying.tree, "it stands at the lie");
    Ok(())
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
