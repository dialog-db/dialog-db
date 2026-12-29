//! An `induce` written with no `:on` writes where its conditions come to
//! hold. A match that held before the commit was written for when it came to
//! hold, and what a person wrote since stands, whatever else the commit
//! changes in the relations the rule reads.
//!
//! Each runs on the volatile and the filesystem providers.

use anyhow::Result;
use dialog_notation::apply::Writer;
use dialog_peer::{Peer, PeerSpace, Session};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(not(target_arch = "wasm32"))]
#[path = "support/filesystem.rs"]
mod filesystem;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

type Repository = dialog_repository::Repository<dialog_credentials::Credential>;

const CONCEPTS: &str = r#"(concept :g/title :the app.g/title :as text)
(concept :g/count :the app.g/count :as integer)
(concept :g/shelf :the app.g/shelf :as text)
(concept :g/gone :the app.g/gone :as boolean)
(concept :g/item :the app.g/item :as {:title text})
(concept :g/named :the app.g/named :as text)
(rule (deduce (?i :g/named ?title)) (?i :g/title ?title) (unless (?i :g/gone true)))
(concept :g/label :the app.g/label :as text)"#;

/// Rules that label an item by its title, by what they read.
const RULES: [(&str, &str); 8] = [
    ("one fact", "(?i :g/title ?title)"),
    ("two facts", "(?i :g/title ?title) (?i :g/count ?count)"),
    ("a blank", "(?i :g/title ?title) (?i :g/count _)"),
    ("an equal", "(?i :g/title ?name) (?title = ?name)"),
    ("a record", "(?i :g/item {:title ?title})"),
    ("a deduced fact", "(?i :g/named ?title)"),
    (
        "an optional fact",
        "(?i :g/title ?title) (?i :g/shelf (option ?shelf))",
    ),
    (
        "an unless",
        "(?i :g/title ?title) (unless (?i :g/gone true))",
    ),
];

fn labels(reads: &str) -> String {
    format!("(induce {{:when #{{{reads}}} :assert #{{(?i :g/label ?title)}}}})")
}

/// All the rules read of an item, but `:g/gone`.
fn item(id: &str, title: &str) -> String {
    format!(
        r#"(assert ({id} :g/title "{title}")) (assert ({id} :g/count 1))
        (assert ({id} :g/item {{:title "{title}"}}))"#
    )
}

async fn notebook<S: PeerSpace + 'static>(
    operator: &Peer<S, Session>,
    repository: &Repository,
) -> Result<Notebook<Peer<S, Session>>>
where
    Peer<S, Session>: Writer,
{
    let name = dialog_peer::helpers::unique_name("branch");
    let branch = repository.branch(name).open().perform(operator).await?;
    let mut notebook = Notebook::on(operator.clone(), branch)?;
    notebook.submit(CONCEPTS).await?;
    Ok(notebook)
}

async fn label<E: Writer>(notebook: &mut Notebook<E>, id: &str) -> Result<Vec<String>> {
    let select = format!("(select ({id} :g/label* ?label))");
    Ok(notebook.submit(&select).await?.0)
}

/// An edited label stands when another item comes, when the item's own facts
/// are said again, and when what an `unless` looks for comes and goes
/// elsewhere. A new item is labelled, and so is the edited one once its title
/// changes.
async fn keeps_an_edit<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    for (reads, body) in RULES {
        let mut desk = notebook(&operator, &repository).await?;
        desk.submit(&labels(body)).await?;
        desk.submit(&item("i:milk", "Milk")).await?;
        let written = label(&mut desk, "i:milk").await?;
        assert_eq!(written, [r#"(i:milk :g/label* "Milk")"#], "{reads}");

        desk.submit(r#"(assert (i:milk :g/label "Oat milk"))"#)
            .await?;
        for commit in [
            &item("i:eggs", "Eggs"),
            &item("i:milk", "Milk"),
            "(assert (i:milk :g/gone false))",
            "(assert (i:rice :g/gone true))",
            "(retract (i:rice :g/gone true))",
            "(retract (i:eggs :g/title _))",
        ] {
            desk.submit(commit).await?;
            let kept = label(&mut desk, "i:milk").await?;
            assert_eq!(
                kept,
                [r#"(i:milk :g/label* "Oat milk")"#],
                "{reads}, after {commit}"
            );
        }
        let eggs = label(&mut desk, "i:eggs").await?;
        assert_eq!(eggs, [r#"(i:eggs :g/label* "Eggs")"#], "{reads}");

        desk.submit(&item("i:milk", "Skimmed milk")).await?;
        let renamed = label(&mut desk, "i:milk").await?;
        assert_eq!(renamed, [r#"(i:milk :g/label* "Skimmed milk")"#], "{reads}");
    }
    Ok(())
}

/// A label taken away stays away.
async fn keeps_a_removal<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    for (reads, body) in RULES {
        let mut desk = notebook(&operator, &repository).await?;
        desk.submit(&labels(body)).await?;
        desk.submit(&item("i:milk", "Milk")).await?;
        desk.submit(r#"(retract (i:milk :g/label "Milk"))"#).await?;
        desk.submit(&item("i:eggs", "Eggs")).await?;
        assert!(label(&mut desk, "i:milk").await?.is_empty(), "{reads}");
    }
    Ok(())
}

/// A match an `unless` kept from holding is written for once what it looks
/// for is taken back, and no other is written again with it.
async fn writes_what_comes_to_hold<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    for (reads, body) in [&RULES[5], &RULES[7]] {
        let mut desk = notebook(&operator, &repository).await?;
        desk.submit(&labels(body)).await?;
        desk.submit("(assert (i:eggs :g/gone true))").await?;
        desk.submit(&item("i:milk", "Milk")).await?;
        desk.submit(&item("i:eggs", "Eggs")).await?;
        desk.submit(r#"(assert (i:milk :g/label "Oat milk"))"#)
            .await?;
        assert!(label(&mut desk, "i:eggs").await?.is_empty(), "{reads}");

        desk.submit("(retract (i:eggs :g/gone true))").await?;
        let eggs = label(&mut desk, "i:eggs").await?;
        assert_eq!(eggs, [r#"(i:eggs :g/label* "Eggs")"#], "{reads}");
        let milk = label(&mut desk, "i:milk").await?;
        assert_eq!(milk, [r#"(i:milk :g/label* "Oat milk")"#], "{reads}");
    }
    Ok(())
}

/// Installed over facts that go on meeting it, it is refused and writes
/// nothing. With an `unless` it is taken, and writes for what holds already.
async fn refuses_one_installed_over_facts<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    for (reads, body) in RULES {
        let mut desk = notebook(&operator, &repository).await?;
        desk.submit(&item("i:milk", "Milk")).await?;
        desk.submit(&item("i:eggs", "Eggs")).await?;
        desk.submit(r#"(assert (i:milk :g/label "Oat milk"))"#)
            .await?;

        let error = desk.submit(&labels(body)).await.err();
        let refused = matches!(
            error.as_ref().and_then(|error| error.downcast_ref()),
            Some(dialog_notation::Error::Unending(facts)) if facts.contains(":g/")
        );
        assert!(refused, "{reads}: {error:?}");
        let milk = [r#"(i:milk :g/label* "Oat milk")"#];
        assert_eq!(label(&mut desk, "i:milk").await?, milk, "{reads}");
        assert!(label(&mut desk, "i:eggs").await?.is_empty(), "{reads}");

        let guarded = format!("{body} (unless (?i :g/label _))");
        desk.submit(&labels(&guarded)).await?;
        assert_eq!(label(&mut desk, "i:milk").await?, milk, "{reads}");
        let eggs = label(&mut desk, "i:eggs").await?;
        assert_eq!(eggs, [r#"(i:eggs :g/label* "Eggs")"#], "{reads}");
    }
    Ok(())
}

/// An optional fact taken back changes the match, which is written for as one
/// without it, there alone.
async fn writes_without_an_optional_fact<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let mut desk = notebook(&operator, &repository).await?;
    let by_shelf = r#"(induce {:when #{(?i :g/title _) (?i :g/shelf (option ?shelf))
        ({:source ?shelf :fallback "none"} coalesce ?label)}
        :assert #{(?i :g/label ?label)}})"#;
    desk.submit(by_shelf).await?;
    for id in ["i:milk", "i:eggs"] {
        desk.submit(&item(id, "Item")).await?;
        desk.submit(&format!(r#"(assert ({id} :g/shelf "3"))"#))
            .await?;
        let shelf = label(&mut desk, id).await?;
        assert_eq!(shelf, [format!(r#"({id} :g/label* "3")"#)]);
    }
    desk.submit(r#"(assert (i:eggs :g/label "Mine"))"#).await?;
    desk.submit(r#"(retract (i:milk :g/shelf "3"))"#).await?;
    let milk = label(&mut desk, "i:milk").await?;
    assert_eq!(milk, [r#"(i:milk :g/label* "none")"#]);
    let eggs = label(&mut desk, "i:eggs").await?;
    assert_eq!(eggs, [r#"(i:eggs :g/label* "Mine")"#]);
    Ok(())
}

/// One that reads what it writes goes on until nothing new holds.
async fn feeds_itself_and_ends<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let mut desk = notebook(&operator, &repository).await?;
    let counts = r#"(induce {:when #{(?i :g/count ?n) (?n < 4) ({:of ?n :with 1} math-sum ?m)}
        :assert #{(?i :g/count ?m)}})"#;
    desk.submit(counts).await?;
    desk.submit("(assert (i:milk :g/count 0))").await?;
    let count = "(select (i:milk :g/count* ?n))";
    assert_eq!(desk.submit(count).await?.0, ["(i:milk :g/count* 4)"]);
    Ok(())
}

/// A rule that only asks whether the branch stands at a revision keeps an
/// edit, as one that doesn't ask. One that takes the revision holds anew at
/// each, and writes again at the next commit to what it reads.
async fn holds_anew_at_each_revision_it_takes<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let label_only = "(?i :g/label ?title)";
    let label_and_revision = "(?i :g/label ?title) (?i :g/seen ?revision)";
    for (revision, writes, kept) in [
        ("_", label_only, "Oat milk"),
        ("?revision", label_and_revision, "Milk"),
    ] {
        let mut desk = notebook(&operator, &repository).await?;
        desk.submit(
            "(concept :g/revision :the dialog.branch/revision :as entity)
             (concept :g/seen :the app.g/seen :as entity)",
        )
        .await?;
        let reads = format!("(?i :g/title ?title) (_ :g/revision {revision} :in :session)");
        let rule = format!("(induce {{:when #{{{reads}}} :assert #{{{writes}}}}})");
        desk.submit(&rule).await?;
        desk.submit(&item("i:milk", "Milk")).await?;
        desk.submit(r#"(assert (i:milk :g/label "Oat milk"))"#)
            .await?;
        desk.submit(&item("i:eggs", "Eggs")).await?;

        let eggs = label(&mut desk, "i:eggs").await?;
        assert_eq!(eggs, [r#"(i:eggs :g/label* "Eggs")"#], "{reads}");
        let milk = label(&mut desk, "i:milk").await?;
        let expected = format!(r#"(i:milk :g/label* "{kept}")"#);
        assert_eq!(milk, [expected], "{reads}");
    }
    Ok(())
}

/// A record that wakes no rule, such as the name of a rule, may come between
/// two commits that run one. The rule writes at the next commit to what it
/// reads, though all it asks for was there before that.
async fn writes_once_a_record_came<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let mut desk = notebook(&operator, &repository).await?;
    desk.submit("(concept :g/name :the dialog.meta/name :as text)")
        .await?;
    desk.submit(&labels("(?i :g/title ?title) (note:on :g/name _)"))
        .await?;
    desk.submit(&item("i:milk", "Milk")).await?;
    assert!(label(&mut desk, "i:milk").await?.is_empty());

    desk.submit(r#"(assert (note:on :g/name "On"))"#).await?;
    desk.submit(&item("i:milk", "Milk")).await?;
    let written = label(&mut desk, "i:milk").await?;
    assert_eq!(written, [r#"(i:milk :g/label* "Milk")"#]);
    Ok(())
}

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
    keeps_a_removal:
        it_keeps_a_removal_on_a_volatile_branch,
        it_keeps_a_removal_on_a_filesystem_branch;
    writes_what_comes_to_hold:
        it_writes_what_comes_to_hold_on_a_volatile_branch,
        it_writes_what_comes_to_hold_on_a_filesystem_branch;
    refuses_one_installed_over_facts:
        it_refuses_one_installed_over_facts_on_a_volatile_branch,
        it_refuses_one_installed_over_facts_on_a_filesystem_branch;
    writes_without_an_optional_fact:
        it_writes_without_an_optional_fact_on_a_volatile_branch,
        it_writes_without_an_optional_fact_on_a_filesystem_branch;
    feeds_itself_and_ends:
        it_feeds_itself_and_ends_on_a_volatile_branch,
        it_feeds_itself_and_ends_on_a_filesystem_branch;
    holds_anew_at_each_revision_it_takes:
        it_holds_anew_at_each_revision_it_takes_on_a_volatile_branch,
        it_holds_anew_at_each_revision_it_takes_on_a_filesystem_branch;
    writes_once_a_record_came:
        it_writes_once_a_record_came_on_a_volatile_branch,
        it_writes_once_a_record_came_on_a_filesystem_branch;
}
