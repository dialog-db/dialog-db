//! What an effect does for a fact a pull brought, where somebody changed what
//! it wrote since (#2164).
//!
//! An effect runs on every replica its fact reaches. For a fact that arrived
//! it does not write a value that was replaced or taken back after the fact,
//! nor take back one written after it. Every other write it makes as for a
//! fact written here.
//!
//! Each runs on the volatile and the filesystem providers.

use anyhow::Result;
use dialog_corpus::{Cardinality, Changes, Update as _, Value};
use dialog_notation::apply::Writer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_repository::{Branch, Download, LayerDeclaration, LayerType};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(not(target_arch = "wasm32"))]
#[path = "support/filesystem.rs"]
mod filesystem;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

type Repository = dialog_repository::Repository<dialog_credentials::Credential>;

const CLAIMS: &str = r#"(claim :g/name :the app.g/name :as text)
(claim :g/known :the app.g/known :as text)
(claim :g/aisle :the app.g/aisle :as text)
(claim :g/tag :the app.g/tag :as text)
(claim :g/stock :the app.g/stock :as text)
(claim :g/list :the app.g/list :as entity)
(claim :g/price :the app.g/price :as integer)
(claim :g/items :the app.g/items :as integer)
(claim :g/total :the app.g/total :as integer)
(claim :g/other :the app.g/other :as text)
(claim :g/add :the app.g/add :as {:item entity :name text})
(claim :g/file :the app.g/file :as {:item entity :aisle text})"#;

/// What a new item is filed under.
const FILES: &str = r#"(effect (?i :g/name _) (assert (?i :g/aisle "unsorted")))"#;

/// A replica holding the claims and `rules`.
async fn replica<S: PeerSpace + 'static>(
    operator: &Peer<S, Session>,
    repository: &Repository,
    rules: &str,
) -> Result<Notebook<Peer<S, Session>>>
where
    Peer<S, Session>: Writer,
{
    let name = dialog_peer::helpers::unique_name("branch");
    let branch = repository.branch(name).open().perform(operator).await?;
    let mut replica = Notebook::on(operator.clone(), branch)?;
    replica.submit(&format!("{CLAIMS}\n{rules}")).await?;
    Ok(replica)
}

/// Pull `from` into `into`, and commit there what fires what arrived.
async fn pull<S: PeerSpace + 'static>(
    into: &mut Notebook<Peer<S, Session>>,
    from: &Notebook<Peer<S, Session>>,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let upstream = into.branch.set_upstream(&from.branch);
    upstream.perform(&into.operator).await?;
    let pull = into.branch.pull(Download::MinimalRanges);
    pull.perform(&into.operator).await?;
    into.submit(r#"(assert (x:1 :g/other "next"))"#).await?;
    into.submit(r#"(retract (x:1 :g/other "next"))"#).await?;
    Ok(())
}

async fn rows<E: Writer>(replica: &mut Notebook<E>, select: &str) -> Result<Vec<String>> {
    Ok(replica.submit(select).await?.0)
}

/// Two replicas that both hold `rules`, and have read one another.
async fn two<S: PeerSpace + 'static>(
    operator: &Peer<S, Session>,
    repository: &Repository,
    rules: &str,
) -> Result<[Notebook<Peer<S, Session>>; 2]>
where
    Peer<S, Session>: Writer,
{
    let theirs = replica(operator, repository, rules).await?;
    let mut ours = replica(operator, repository, "").await?;
    pull(&mut ours, &theirs).await?;
    Ok([theirs, ours])
}

/// `steps` are written at one replica, apart; then the two exchange what they
/// hold until neither has news, and `select` answers `expected` in both all
/// along.
async fn exchange<S: PeerSpace + 'static>(
    [theirs, ours]: &mut [Notebook<Peer<S, Session>>; 2],
    steps: &[&str],
    select: &str,
    expected: &[&str],
    case: &str,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    for step in steps {
        theirs.submit(step).await?;
    }
    assert_eq!(rows(theirs, select).await?, expected, "{case}: written");
    for round in 1..=2 {
        pull(ours, theirs).await?;
        assert_eq!(rows(ours, select).await?, expected, "{case}: ours, {round}");
        pull(theirs, ours).await?;
        let read = rows(theirs, select).await?;
        assert_eq!(read, expected, "{case}: theirs, {round}");
    }
    Ok(())
}

/// Butter is added, filed under "unsorted" by the effect and under "dairy" by
/// a person. It stays there on both replicas, whatever the effect fires on: a
/// stored fact, one concluded from it, one a command had stored, and a command
/// another effect sends for it.
async fn keeps_an_edit<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let concluded = r#"(assert (?i :g/known ?n) (?i :g/name ?n))
        (effect (?i :g/known _) (assert (?i :g/aisle "unsorted")))"#;
    let command =
        format!("(effect (_ :g/add! {{:item ?i :name ?n}}) (assert (?i :g/name ?n)))\n{FILES}");
    let sent = r#"(effect (?i :g/name _) (assert (:g/file! {:item ?i :aisle "unsorted"})))
        (effect (_ :g/file! {:item ?i :aisle ?a}) (assert (?i :g/aisle ?a)))"#;
    let adds = r#"(assert (item:1 :g/name "butter"))"#;
    let invokes = r#"(:g/add! {:item item:1 :name "butter"})"#;
    for (case, rules, add) in [
        ("stored", FILES, adds),
        ("concluded", concluded, adds),
        ("stored by a command", &command, invokes),
        ("sent on as a command", sent, adds),
    ] {
        let mut both = two(&operator, &repository, rules).await?;
        let edit = r#"(assert (item:1 :g/aisle "dairy"))"#;
        let read = "(select (?i :g/aisle* ?a))";
        let dairy = [r#"(item:1 :g/aisle* "dairy")"#];
        exchange(&mut both, &[add, edit], read, &dairy, case).await?;
    }

    // Among so many facts that what a pull brings waits in the root of the
    // tree, and is read from there.
    let mut both = two(&operator, &repository, FILES).await?;
    let read = "(select (item:1 :g/aisle* ?a))";
    let many: String = (0..400)
        .map(|at| format!("(assert (x:{at} :g/other \"note {at}\"))\n"))
        .collect();
    exchange(&mut both, &[&many], read, &[], "many").await?;
    let edit = r#"(assert (item:1 :g/aisle "dairy"))"#;
    let dairy = [r#"(item:1 :g/aisle* "dairy")"#];
    exchange(&mut both, &[adds, edit], read, &dairy, "among many").await?;
    Ok(())
}

/// What the effect added and a person took back stays away. A fact that calls
/// for it again brings it back, on both replicas.
async fn keeps_a_retraction<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let rules = r#"(effect (?i :g/stock "low") (assert (?i :g/tag* "buy")))"#;
    let low = r#"(assert (item:1 :g/stock "low"))"#;
    let filled = r#"(assert (item:1 :g/stock "full")) (retract (item:1 :g/tag "buy"))"#;
    let read = "(select (?i :g/tag* ?t))";
    let mut both = two(&operator, &repository, rules).await?;
    let taken = r#"(retract (item:1 :g/tag "buy"))"#;
    exchange(&mut both, &[low, taken], read, &[], "taken back").await?;

    let mut both = two(&operator, &repository, rules).await?;
    exchange(&mut both, &[low, filled], read, &[], "filled").await?;
    let buy = [r#"(item:1 :g/tag* "buy")"#];
    exchange(&mut both, &[low], read, &buy, "low again").await?;

    let mut both = two(&operator, &repository, rules).await?;
    exchange(&mut both, &[low, filled, low], read, &buy, "in one pull").await
}

/// An effect that takes a value back leaves one written after its fact, and
/// takes one written before it.
async fn keeps_what_was_written_after<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let takes = r#"(effect (?i :g/name _) (retract (?i :g/tag "new")))"#;
    let name = r#"(assert (item:1 :g/name "butter"))"#;
    let tag = r#"(assert (item:1 :g/tag "new"))"#;
    let new = r#"(item:1 :g/tag "new")"#;
    for (case, steps, expected) in [
        ("after", [name, tag], vec![new]),
        ("before", [tag, name], vec![]),
    ] {
        let mut theirs = replica(&operator, &repository, "").await?;
        let mut ours = replica(&operator, &repository, takes).await?;
        for step in steps {
            theirs.submit(step).await?;
        }
        pull(&mut ours, &theirs).await?;
        let read = rows(&mut ours, "(select (?i :g/tag ?t))").await?;
        assert_eq!(read, expected, "{case}");
    }
    Ok(())
}

/// Two replicas each add an item, and an effect on the price writes what a
/// rule says of the whole list. The one that pulls writes it for both items,
/// though the other wrote its own result after its item.
async fn writes_a_result_over_both<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    for (fold, alone, together) in [("(count ?i)", [1, 1], 2), ("(max ?p)", [3, 5], 5)] {
        let rules = format!(
            "(assert (?l :g/items {fold}) (?i :g/list ?l) (?i :g/price ?p))
             (effect (?i :g/price _) (?i :g/list ?l) (?l :g/items ?n) (assert (?l :g/total ?n)))"
        );
        let read = "(select (?l :g/total ?n))";
        let total = |n: i32| [format!("(list:1 :g/total {n})")];
        for [ours_first, theirs_first] in [[0, 0], [0, 3], [3, 0]] {
            let case = format!("{fold}, {ours_first} and {theirs_first} saves before");
            let [mut theirs, mut ours] = two(&operator, &repository, &rules).await?;
            let sides = [(&mut ours, ours_first), (&mut theirs, theirs_first)];
            for (at, (side, saves)) in sides.into_iter().enumerate() {
                for save in 0..saves {
                    let note = format!(r#"(assert (x:2 :g/other "{save}"))"#);
                    side.submit(&note).await?;
                }
                let (item, price) = (at + 1, 3 + 2 * at);
                side.submit(&format!(
                    "(assert (item:{item} :g/list list:1)) (assert (item:{item} :g/price {price}))"
                ))
                .await?;
                assert_eq!(rows(side, read).await?, total(alone[at]), "{case}: alone");
            }
            pull(&mut ours, &theirs).await?;
            let read_there = rows(&mut ours, read).await?;
            assert_eq!(read_there, total(together), "{case}: ours");
            pull(&mut theirs, &ours).await?;
            let read_there = rows(&mut theirs, read).await?;
            assert_eq!(read_there, total(together), "{case}: theirs");
        }
    }
    Ok(())
}

/// An effect only the replica that pulls holds still fires for what arrives.
async fn fires_for_who_has_none<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let mut theirs = replica(&operator, &repository, "").await?;
    let mut ours = replica(&operator, &repository, FILES).await?;
    theirs
        .submit(r#"(assert (item:1 :g/name "butter"))"#)
        .await?;
    pull(&mut ours, &theirs).await?;
    let read = rows(&mut ours, "(select (?i :g/aisle ?a))").await?;
    assert_eq!(read, [r#"(item:1 :g/aisle "unsorted")"#]);
    Ok(())
}

/// `is` as the `the` of `item:1` in `memory:a`.
fn layered(the: &str, is: &str) -> Result<Changes> {
    let mut changes = Changes::new();
    let is = Value::String(is.into());
    changes.associate_in(
        "memory:a".parse()?,
        the.parse()?,
        "item:1".parse()?,
        is,
        Cardinality::One,
    );
    Ok(changes)
}

/// `changes` committed through a stack of `branch` opened for it.
async fn stacked<S: PeerSpace + 'static>(
    operator: &Peer<S, Session>,
    branch: &Branch,
    changes: Changes,
) -> Result<()> {
    branch.refresh(operator).await?;
    let stack = branch.stack().perform(operator).await?;
    stack.assert(changes).perform(operator).await?;
    branch.refresh(operator).await?;
    Ok(())
}

/// The same in a durable layer: the fact, what the effect writes and the edit
/// are of the layer.
async fn keeps_an_edit_in_a_layer<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let rules = r#"(effect (?i :g/name _ :in memory:a)
        (assert (?i :g/aisle "unsorted" :in memory:a)))"#;
    for (edits, expected) in [(false, "unsorted"), (true, "dairy")] {
        let theirs = replica(&operator, &repository, rules).await?;
        let layer = LayerDeclaration::new("memory:a".parse()?, LayerType::Branch);
        let stack = theirs.branch.stack().perform(&operator).await?;
        stack.assert(layer).perform(&operator).await?;
        theirs.branch.refresh(&operator).await?;
        let ours = replica(&operator, &repository, "").await?;
        let upstream = ours.branch.set_upstream(&theirs.branch);
        upstream.perform(&operator).await?;
        let pull = || ours.branch.pull(Download::MinimalRanges).perform(&operator);
        pull().await?;
        stacked(&operator, &ours.branch, layered("app.g/other", "a")?).await?;

        stacked(&operator, &theirs.branch, layered("app.g/name", "butter")?).await?;
        if edits {
            stacked(&operator, &theirs.branch, layered("app.g/aisle", "dairy")?).await?;
        }
        pull().await?;
        stacked(&operator, &ours.branch, layered("app.g/other", "b")?).await?;
        let stack = ours.branch.stack().perform(&operator).await?;
        let held = aisles(&operator, &stack).await?;
        assert_eq!(held, [expected], "edited: {edits}");
    }
    Ok(())
}

/// The aisles of `item:1` through `stack`.
async fn aisles<S: PeerSpace + 'static>(
    operator: &Peer<S, Session>,
    stack: &dialog_repository::Stack,
) -> Result<Vec<String>>
where
    Peer<S, Session>: Writer,
{
    use dialog_query::attribute::Relation as AttributeRelation;
    use dialog_query::query::Output as _;
    use dialog_query::{Any, AttributeQuery, Term};
    let the = AttributeRelation::from("app.g/aisle".parse::<dialog_corpus::Relation>()?);
    let query = AttributeQuery::new(
        Term::from(the),
        Term::<dialog_corpus::Entity>::var("of"),
        Term::<Any>::var("is"),
        Term::<Vec<u8>>::blank(),
        None,
    );
    let reader = stack.query();
    let rows = reader.select(query).perform(operator).try_vec().await?;
    let text = |value: &Value| match value {
        Value::String(text) => text.clone(),
        other => format!("{other:?}"),
    };
    Ok(rows.iter().map(|row| text(row.is())).collect())
}

/// A session and a fresh repository, on the volatile provider.
async fn volatile() -> Result<(
    Peer<dialog_storage::provider::storage::VolatileSpace, Session>,
    Repository,
)> {
    let (operator, profile) = dialog_peer::helpers::test_session_with_peer().await;
    let repository = dialog_peer::helpers::test_repo(&operator, &profile).await;
    Ok((operator, repository))
}

/// Each scenario as two tests: on the volatile provider, and on the
/// filesystem one. The second is native only: in the browser a branch is
/// kept in IndexedDB and OPFS, and the web run of the first pins the same
/// scenario there.
macro_rules! on_both_providers {
    ($($scenario:ident: $volatile:ident, $filesystem:ident;)*) => {$(
        #[dialog_common::test]
        async fn $volatile() -> Result<()> {
            let (operator, repository) = volatile().await?;
            $scenario(operator, repository).await
        }

        #[cfg(not(target_arch = "wasm32"))]
        #[dialog_common::test]
        async fn $filesystem() -> Result<()> {
            let root = tempfile::tempdir()?;
            let (operator, repository) = filesystem::repository(root.path()).await?;
            $scenario(operator, repository).await
        }
    )*};
}

on_both_providers! {
    keeps_an_edit:
        it_keeps_an_edit_on_a_volatile_branch,
        it_keeps_an_edit_on_a_filesystem_branch;
    keeps_a_retraction:
        it_keeps_a_retraction_on_a_volatile_branch,
        it_keeps_a_retraction_on_a_filesystem_branch;
    keeps_what_was_written_after:
        it_keeps_what_was_written_after_on_a_volatile_branch,
        it_keeps_what_was_written_after_on_a_filesystem_branch;
    writes_a_result_over_both:
        it_writes_a_result_over_both_on_a_volatile_branch,
        it_writes_a_result_over_both_on_a_filesystem_branch;
    fires_for_who_has_none:
        it_fires_for_who_has_none_on_a_volatile_branch,
        it_fires_for_who_has_none_on_a_filesystem_branch;
    keeps_an_edit_in_a_layer:
        it_keeps_an_edit_in_a_layer_on_a_volatile_branch,
        it_keeps_an_edit_in_a_layer_on_a_filesystem_branch;
}
