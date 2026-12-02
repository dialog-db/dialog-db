//! Definitions kept on the branch: what a document defines is read back
//! by an analyzer that never saw the document
//! (`design/macros/definitions-on-the-branch.md`, sections 10 and 12).
//!
//! The harness the pieces share: a fresh analyzer on the same branch, a
//! second replica that pulls, and two replicas that bind one name and
//! signature concurrently. Every test here fails until pieces 2 (writing
//! a definition) and 3 (analysis from the stack) land. It lives on its own
//! branch, `definitions/harness`, so the tree's default run stays green
//! until then; it is not `#[ignore]`d.
//!
//! Most tests here sync two branches of one repository, the second
//! pulling from the first with `set_upstream`, and say so in their names.
//! Two peers that sync through a provisioned S3 server are
//! `two_peers`, behind `integration-tests`.

use anyhow::Result;
use dialog_notation::apply::Writer;
use dialog_notation::{Analyzer, Answer, ApplyError, apply, check};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_repository::Branch;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// A concept of to-dos, defined by one document.
const TODO: &str = r#"
    (concept (todo ?t title: ?x)
      (xyz.todo/title of: ?t is: ?x as: :text cardinality: :one))"#;

/// The same name and signature over another attribute. Under the
/// maintainer's model (`design/macros/definitions-on-the-branch.md` on
/// `research-data`, section 14) that is a different concept taking over
/// the name, not another version of `todo`: whichever loses the name
/// stays a live definition, found by its entity.
const TODO_OTHER: &str = r#"
    (concept (todo ?t title: ?x)
      (xyz.todo.other/title of: ?t is: ?x as: :text cardinality: :one))"#;

/// A fresh analyzer, as an embedder opening the branch has: it has read
/// nothing.
pub fn fresh() -> Result<Analyzer> {
    Ok(Analyzer::new()?.with_policies(dialog_html::policies()))
}

/// A document applied to `branch` through `analyzer`, and its answers as
/// text, sorted.
pub async fn submit<E: Writer>(
    analyzer: &mut Analyzer,
    branch: &Branch,
    operator: &E,
    text: &str,
) -> Result<Vec<String>, ApplyError> {
    let checked = check(analyzer, text);
    let applied = apply(branch, &checked, operator).await?;
    let mut rows = Vec::new();
    for form in applied.answers.forms {
        if let Ok(Answer::Rows(answered)) = form.answered {
            rows.extend(answered.iter().map(ToString::to_string));
        }
    }
    rows.sort();
    Ok(rows)
}

/// The operator of a volatile peer's session.
type Operator =
    dialog_peer::Peer<dialog_storage::provider::storage::VolatileSpace, dialog_peer::Session>;

/// Two branches of one repository, one operator: `here` and `there`.
/// Not two peers: see `two_peers` for those.
pub struct Branches {
    pub operator: Operator,
    pub here: Branch,
    pub there: Branch,
}

impl Branches {
    /// Two fresh branches, on the volatile provider.
    pub async fn open() -> Result<Self> {
        let (operator, peer) = test_session_with_peer().await;
        let repo = test_repo(&operator, &peer).await;
        let here = repo.branch("main").open().perform(&operator).await?;
        let there = repo.branch("other").open().perform(&operator).await?;
        Ok(Self {
            operator,
            here,
            there,
        })
    }

    /// `into` pulls from `from`, merging what `from` holds.
    pub async fn pull(&self, into: &Branch, from: &Branch) -> Result<()> {
        into.set_upstream(from).perform(&self.operator).await?;
        into.pull(dialog_repository::Download::MinimalRanges)
            .perform(&self.operator)
            .await?;
        Ok(())
    }
}

/// What a fresh analyzer on `branch` asks of the to-dos: answered only
/// if it resolved `todo` from what the branch holds.
async fn asked<E: Writer>(branch: &Branch, operator: &E) -> Result<Vec<String>> {
    Ok(submit(
        &mut fresh()?,
        branch,
        operator,
        "(select (todo ?t title: ?x))",
    )
    .await?)
}

/// What one analyzer defines and writes, an analyzer that never saw the
/// definition reads: it resolves `todo` from the branch.
async fn fresh_analyzer_answers<E: Writer>(branch: &Branch, operator: &E) -> Result<()> {
    let mut writer = fresh()?;
    submit(
        &mut writer,
        branch,
        operator,
        &format!(r#"{TODO} (assert (todo todo:1 title: "milk"))"#),
    )
    .await?;
    assert_eq!(
        asked(branch, operator).await?,
        vec![r#"(xyz.todo todo:1 title: "milk")"#],
        "a fresh analyzer resolves the stored definition"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_answers_through_a_fresh_analyzer_on_a_volatile_branch() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    fresh_analyzer_answers(&branch, &operator).await
}

/// On the filesystem provider. Native only: in the browser a peer is kept
/// in IndexedDB and OPFS, and the web run of
/// `it_answers_through_a_fresh_analyzer_on_a_volatile_branch` pins it
/// there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_answers_through_a_fresh_analyzer_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, branch) = support::filesystem::branch(root.path()).await?;
    fresh_analyzer_answers(&branch, &operator).await
}

/// A second branch that pulls a definition and the facts written under
/// it answers through a fresh analyzer: the definition syncs as any fact.
#[dialog_common::test]
async fn it_answers_on_a_second_branch_after_a_pull() -> Result<()> {
    let replicas = Branches::open().await?;
    submit(
        &mut fresh()?,
        &replicas.here,
        &replicas.operator,
        &format!(r#"{TODO} (assert (todo todo:1 title: "milk"))"#),
    )
    .await?;
    replicas.pull(&replicas.there, &replicas.here).await?;
    assert_eq!(
        asked(&replicas.there, &replicas.operator).await?,
        vec![r#"(xyz.todo todo:1 title: "milk")"#]
    );
    Ok(())
}

/// Two branches bind one name and signature, each to its own concept, and
/// each pulls the other's. Both then resolve the name to one definition, the
/// same on both, whichever that is: an election under cardinality one,
/// silent (section 10, "Concurrency"). The loser's definition is kept,
/// found by the source map that names it under `todo`. The loser is a
/// different concept, and stays live under its entity (section 14).
///
/// Which one wins is computed from the claims' standings once piece 2
/// says how a binding is read: the test then names the winner, not only
/// that the two agree.
#[dialog_common::test]
async fn it_resolves_a_name_bound_on_two_branches_to_one_definition_on_both() -> Result<()> {
    let replicas = Branches::open().await?;
    submit(
        &mut fresh()?,
        &replicas.here,
        &replicas.operator,
        &format!(r#"{TODO} (assert (todo todo:1 title: "here"))"#),
    )
    .await?;
    submit(
        &mut fresh()?,
        &replicas.there,
        &replicas.operator,
        &format!(r#"{TODO_OTHER} (assert (todo todo:1 title: "there"))"#),
    )
    .await?;
    replicas.pull(&replicas.there, &replicas.here).await?;
    replicas.pull(&replicas.here, &replicas.there).await?;

    let here = asked(&replicas.here, &replicas.operator).await?;
    let there = asked(&replicas.there, &replicas.operator).await?;
    assert_eq!(here, there, "both resolve `todo` to one definition");
    assert!(
        here == vec![r#"(xyz.todo todo:1 title: "here")"#]
            || here == vec![r#"(xyz.todo.other todo:1 title: "there")"#],
        "to one of the two: {here:?}"
    );
    let definitions = submit(
        &mut fresh()?,
        &replicas.here,
        &replicas.operator,
        "(select (syntax.source/definition of: ?s is: ?d))",
    )
    .await?;
    assert_eq!(
        definitions.len(),
        2,
        "both definitions are kept, each with its source map: {definitions:?}"
    );
    Ok(())
}

/// One concept under two names: the same relation, under another label
/// and another name. The maintainer decided (2026-12-02) that a
/// definition's entity holds neither its name nor its labels, so both
/// names bind ONE definition entity, and a fresh analyzer answers both.
#[dialog_common::test]
async fn it_binds_two_names_over_the_same_relations_to_one_definition() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    submit(
        &mut fresh()?,
        &branch,
        &operator,
        r#"(concept (todo ?t title: ?x)
             (xyz.todo/title of: ?t is: ?x as: :text cardinality: :one))
           (concept (task ?t name: ?x)
             (xyz.todo/title of: ?t is: ?x as: :text cardinality: :one))
           (assert (todo todo:1 title: "milk"))"#,
    )
    .await?;
    for asked in [
        "(select (todo ?t title: ?x))",
        "(select (task ?t name: ?x))",
    ] {
        assert_eq!(
            submit(&mut fresh()?, &branch, &operator, asked).await?,
            vec![r#"(xyz.todo todo:1 title: "milk")"#],
            "{asked} answers through a fresh analyzer"
        );
    }
    let bound = submit(
        &mut fresh()?,
        &branch,
        &operator,
        "(select (syntax.binding/definition of: ?b is: ?d))",
    )
    .await?;
    let definitions: std::collections::BTreeSet<&str> = bound
        .iter()
        .filter_map(|row| {
            row.split_whitespace()
                .find(|word| word.starts_with("definition:"))
        })
        .map(|word| word.trim_end_matches(')'))
        .collect();
    assert_eq!(bound.len(), 2, "two bindings, one per name: {bound:?}");
    assert_eq!(definitions.len(), 1, "both bind one definition: {bound:?}");
    Ok(())
}

/// Two peers, each with a store of its own, syncing one repository
/// through a provisioned S3 server: a definition one writes and pushes,
/// the other pulls and answers through a fresh analyzer. This is the
/// property asked for: definitions syncing between peers, not only
/// between branches.
///
/// Native and behind `integration-tests` only, as `dialog-repository`'s
/// own two-site test (`it_ships_blobs_on_push_and_hydrates_on_read`) is:
/// the server is provisioned natively, and this crate does not declare
/// `web-integration-tests`, so no web run covers two peers. The
/// single-peer tests above run on the web as on native.
#[cfg(all(not(target_arch = "wasm32"), feature = "integration-tests"))]
mod two_peers {
    use super::{TODO, asked, fresh, submit};
    use anyhow::Result;
    use dialog_capability::Subject;
    use dialog_effects::storage::Location;
    use dialog_peer::helpers::{open_peer, test_storage, unique_name};
    use dialog_remote_s3::helpers::S3Address;
    use dialog_remote_s3::{Address as S3SiteAddress, S3Credential};
    use dialog_repository::{Branch, RepositoryExt as _, contact};
    use dialog_varsig::Did;

    /// The DID a peer reached at `address` goes by: `did:web` of the
    /// endpoint's origin, the bucket a path segment for a path-style
    /// endpoint. Worked out here as `dialog-repository`'s `peer_did` does,
    /// which is private to it: an application is given a peer's DID, and
    /// a test of a provisioned server has only its address.
    fn peer(address: &S3SiteAddress) -> Result<Did> {
        let endpoint = address.endpoint();
        let host = endpoint
            .host_str()
            .ok_or_else(|| anyhow::anyhow!("no host in {endpoint}"))?;
        let mut did = match endpoint.port() {
            Some(port) => format!("did:web:{host}%3A{port}"),
            None => format!("did:web:{host}"),
        };
        if address.path_style() {
            did.push(':');
            did.push_str(address.bucket());
        }
        Ok(did.parse()?)
    }

    /// A peer with a store of its own, its session, and the `main` branch
    /// of the repository `subject` (a new one where `subject` is `None`),
    /// pushing to and pulling from that repository on the S3 server.
    async fn joined(
        s3: &S3Address,
        subject: Option<Did>,
    ) -> Result<(
        dialog_peer::Peer<dialog_storage::provider::storage::VolatileSpace, dialog_peer::Session>,
        Branch,
        Did,
    )> {
        let profile =
            open_peer(test_storage().await, Location::profile(unique_name("peer"))).await?;
        let operator = profile
            .session(b"test")
            .space(profile.state())
            .allow(Subject::any())
            .await?;
        let repo = profile
            .space(unique_name("notes"))
            .open()
            .perform(&operator)
            .await?;
        let subject = subject.unwrap_or_else(|| repo.did());
        let site = S3SiteAddress::builder(&s3.endpoint)
            .region("us-east-1")
            .bucket(&s3.bucket)
            .build()?;
        profile
            .secrets()
            .site(&site)
            .save(S3Credential::new(&s3.access_key_id, &s3.secret_access_key))
            .perform(&profile)
            .await?;
        let did = peer(&site)?;
        contact(&did)
            .add_address(site)
            .name("origin")
            .perform(&operator)
            .await?;
        let origin = contact(&did)
            .connect()
            .repository(subject.clone())
            .open()
            .perform(&operator)
            .await?;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let remote = origin.branch("main").open().perform(&operator).await?;
        branch.set_upstream(remote).perform(&operator).await?;
        Ok((operator, branch, subject))
    }

    /// A definition written and pushed by one peer, pulled by another,
    /// answers there through a fresh analyzer.
    #[dialog_common::test]
    async fn it_answers_on_a_second_peer_after_a_pull(s3: S3Address) -> Result<()> {
        let (writer, written, subject) = joined(&s3, None).await?;
        submit(
            &mut fresh()?,
            &written,
            &writer,
            &format!(r#"{TODO} (assert (todo todo:1 title: "milk"))"#),
        )
        .await?;
        written.push().perform(&writer).await?;

        let (reader, read, _) = joined(&s3, Some(subject)).await?;
        read.pull(dialog_repository::Download::MinimalRanges)
            .perform(&reader)
            .await?;
        // The facts crossed: an analyzer told the concept reads them. This
        // holds today; what follows fails until a definition crosses too.
        assert_eq!(
            submit(
                &mut fresh()?,
                &read,
                &reader,
                &format!("{TODO} (select (todo ?t title: ?x))"),
            )
            .await?,
            vec![r#"(xyz.todo todo:1 title: "milk")"#],
            "the pulled facts are there"
        );
        assert_eq!(
            asked(&read, &reader).await?,
            vec![r#"(xyz.todo todo:1 title: "milk")"#]
        );
        Ok(())
    }
}

#[cfg(not(target_arch = "wasm32"))]
mod support {
    pub mod filesystem;
}
