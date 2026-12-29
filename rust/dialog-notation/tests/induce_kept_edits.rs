//! An `induce` written with no `:on` writes where its conditions come to
//! hold. A match that held before the commit was written for when it came to
//! hold, and what a person wrote since stands, whatever else the commit
//! changes in the relations the rule reads.
//!
//! Of what a pull brings it fills what is empty and replaces nothing: a value
//! that came beside the facts it reads may be an edit made after them. A value
//! somebody took back is not written again, though it arrives with its fact.
//!
//! Each runs on the volatile and the filesystem providers.

use anyhow::Result;
use dialog_notation::apply::Writer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_repository::Download;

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
(concept :g/label :the app.g/label :as text)
(concept :g/tag :the app.g/tag :as text)"#;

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

/// A rule that also reads a record that wakes no rule, such as the revision a
/// branch stands at, writes at each commit to what it reads. An `unless` keeps
/// an edit there.
async fn keeps_an_edit_beside_a_record_by_an_unless<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    for (unless, kept) in [("", "Milk"), ("(unless (?i :g/label _))", "Oat milk")] {
        let mut desk = notebook(&operator, &repository).await?;
        desk.submit("(concept :g/revision :the dialog.branch/revision :as entity)")
            .await?;
        let reads = format!("(?i :g/title ?title) (_ :g/revision _ :in :session) {unless}");
        desk.submit(&labels(&reads)).await?;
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

/// A record that wakes no rule where a pull brings it, such as the name of a
/// rule another device wrote. The rule writes at the next commit to what it
/// reads, though all it asks for was there before that.
async fn writes_once_a_record_came<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let mut desk = notebook(&operator, &repository).await?;
    desk.submit("(concept :g/name :the dialog.meta/name :as any)")
        .await?;
    desk.submit(&labels("(?i :g/title ?title) (_ :g/name :later)"))
        .await?;
    desk.submit(&item("i:milk", "Milk")).await?;
    assert!(label(&mut desk, "i:milk").await?.is_empty());

    let mut other = notebook(&operator, &repository).await?;
    let named = "(induce {:when #{(?i :g/shelf _)} :assert #{(?i :g/gone true)}} @name :later)";
    other.submit(named).await?;
    bring(&mut desk, &other).await?;
    assert!(label(&mut desk, "i:milk").await?.is_empty());
    desk.submit(&item("i:milk", "Milk")).await?;
    let written = label(&mut desk, "i:milk").await?;
    assert_eq!(written, [r#"(i:milk :g/label* "Milk")"#]);
    Ok(())
}

/// Brings `into` what `from` holds, with no commit of its own.
async fn bring<S: PeerSpace + 'static>(
    into: &mut Notebook<Peer<S, Session>>,
    from: &Notebook<Peer<S, Session>>,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    into.branch
        .set_upstream(&from.branch)
        .perform(&into.operator)
        .await?;
    into.branch
        .pull(Download::MinimalRanges)
        .perform(&into.operator)
        .await?;
    Ok(())
}

/// As [`bring`], with the commit its rules run in.
async fn pull<S: PeerSpace + 'static>(
    into: &mut Notebook<Peer<S, Session>>,
    from: &Notebook<Peer<S, Session>>,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    bring(into, from).await?;
    into.submit("(assert (i:none :g/count 0))").await?;
    into.submit("(retract (i:none :g/count 0))").await?;
    Ok(())
}

/// An edit stands on every device it reaches: on one that holds the rule, on a
/// new one, and on the first once it hears from them.
async fn keeps_an_edit_a_pull_brings<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let edited = [r#"(i:milk :g/label* "Oat milk")"#];
    for (reads, body) in RULES {
        let mut first = notebook(&operator, &repository).await?;
        first.submit(&labels(body)).await?;
        let mut second = notebook(&operator, &repository).await?;
        pull(&mut second, &first).await?;
        first.submit(&item("i:milk", "Milk")).await?;
        first
            .submit(r#"(assert (i:milk :g/label "Oat milk"))"#)
            .await?;

        pull(&mut second, &first).await?;
        assert_eq!(label(&mut second, "i:milk").await?, edited, "{reads}");
        let mut new = notebook(&operator, &repository).await?;
        pull(&mut new, &first).await?;
        assert_eq!(label(&mut new, "i:milk").await?, edited, "{reads}: new");
        new.submit(&item("i:eggs", "Eggs")).await?;
        let eggs = label(&mut new, "i:eggs").await?;
        assert_eq!(eggs, [r#"(i:eggs :g/label* "Eggs")"#], "{reads}: new");
        for _ in 0..2 {
            pull(&mut first, &second).await?;
            pull(&mut second, &new).await?;
            pull(&mut new, &first).await?;
        }
        for desk in [&mut first, &mut second, &mut new] {
            assert_eq!(label(desk, "i:milk").await?, edited, "{reads}: all");
            let eggs = label(desk, "i:eggs").await?;
            assert_eq!(eggs, [r#"(i:eggs :g/label* "Eggs")"#], "{reads}: all");
        }
    }
    Ok(())
}

/// A value taken back stays away on every device, whether the removal arrives
/// with the fact the value was written for or after it. So does one tag of
/// several, and what the person wrote beside it stands.
async fn keeps_a_removal_a_pull_brings<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let tag = "(induce {:when #{(?i :g/title ?title)} :assert #{(?i :g/tag* ?title)}})";
    let nothing: [&str; 0] = [];
    for (reads, body) in RULES {
        for apart in [false, true] {
            let mut first = notebook(&operator, &repository).await?;
            first.submit(&format!("{} {tag}", labels(body))).await?;
            let mut second = notebook(&operator, &repository).await?;
            pull(&mut second, &first).await?;
            let items = format!("{} {}", item("i:milk", "Milk"), item("i:eggs", "Eggs"));
            first.submit(&items).await?;
            if apart {
                pull(&mut second, &first).await?;
            }
            first
                .submit(r#"(retract (i:milk :g/label "Milk")) (retract (i:milk :g/tag "Milk"))"#)
                .await?;
            first.submit(r#"(assert (i:milk :g/tag* "cold"))"#).await?;
            assert_eq!(label(&mut first, "i:milk").await?, nothing, "{reads}");

            for _ in 0..2 {
                pull(&mut second, &first).await?;
                pull(&mut first, &second).await?;
            }
            for desk in [&mut first, &mut second] {
                let at = format!("{reads}, apart: {apart}");
                assert_eq!(label(desk, "i:milk").await?, nothing, "{at}");
                let eggs = label(desk, "i:eggs").await?;
                assert_eq!(eggs, [r#"(i:eggs :g/label* "Eggs")"#], "{at}");
                let tags = desk.submit("(select (i:milk :g/tag ?tag))").await?.0;
                assert_eq!(tags, [r#"(i:milk :g/tag "cold")"#], "{at}");
            }
        }
    }
    Ok(())
}

/// A sign taken down stays down where one rule fills the label the sign is
/// written for by another, in a later round of the same commit.
async fn keeps_a_removal_from_what_another_rule_fills<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let sign = "(concept :g/sign :the app.g/sign :as text)";
    let signs = "(induce {:when #{(?i :g/label ?label)} :assert #{(?i :g/sign ?label)}})";
    let mut desk = notebook(&operator, &repository).await?;
    let title = labels("(?i :g/title ?title)");
    desk.submit(&format!("{sign} {title} {signs}")).await?;
    let mut plain = notebook(&operator, &repository).await?;
    plain.submit(sign).await?;
    let items = format!("{} {}", item("i:milk", "Milk"), item("i:eggs", "Eggs"));
    plain
        .submit(&format!(r#"{items} (assert (i:milk :g/sign "Fresh"))"#))
        .await?;
    plain
        .submit(r#"(retract (i:milk :g/sign "Fresh"))"#)
        .await?;

    pull(&mut desk, &plain).await?;
    for (id, title) in [("i:milk", "Milk"), ("i:eggs", "Eggs")] {
        let named = [format!(r#"({id} :g/label* "{title}")"#)];
        assert_eq!(label(&mut desk, id).await?, named);
    }
    let shown = desk.submit("(select (?i :g/sign ?sign))").await?.0;
    assert_eq!(shown, [r#"(i:eggs :g/sign "Eggs")"#]);
    Ok(())
}

/// What a device without the rule wrote is labelled where there is no label.
/// A changed title leaves the label there is, until a commit made beside the
/// rule changes it.
async fn fills_what_a_pull_left_empty<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    for (reads, body) in RULES {
        let mut desk = notebook(&operator, &repository).await?;
        desk.submit(&labels(body)).await?;
        let mut plain = notebook(&operator, &repository).await?;
        plain.submit(&item("i:milk", "Milk")).await?;
        pull(&mut desk, &plain).await?;
        let milk = label(&mut desk, "i:milk").await?;
        assert_eq!(milk, [r#"(i:milk :g/label* "Milk")"#], "{reads}");

        plain.submit(&item("i:milk", "Oat milk")).await?;
        bring(&mut desk, &plain).await?;
        desk.submit(&item("i:eggs", "Eggs")).await?;
        let kept = label(&mut desk, "i:milk").await?;
        assert_eq!(kept, [r#"(i:milk :g/label* "Milk")"#], "{reads}");
        let eggs = label(&mut desk, "i:eggs").await?;
        assert_eq!(eggs, [r#"(i:eggs :g/label* "Eggs")"#], "{reads}");

        plain.submit(&item("i:rice", "Rice")).await?;
        bring(&mut desk, &plain).await?;
        desk.submit(&item("i:milk", "Skimmed milk")).await?;
        let own = label(&mut desk, "i:milk").await?;
        assert_eq!(own, [r#"(i:milk :g/label* "Skimmed milk")"#], "{reads}");
        let rice = label(&mut desk, "i:rice").await?;
        assert_eq!(rice, [r#"(i:rice :g/label* "Rice")"#], "{reads}");
    }
    Ok(())
}

/// The first commit of a device that has made none takes what it pulled as
/// met: an item that came from a device without the rule stays unlabelled
/// there. The next commit of the device that wrote the item labels it once the
/// rule is there, and so does the next one of the device that wrote the rule,
/// whatever they write, and all three end alike.
async fn leaves_an_item_to_who_wrote_it<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let unrelated = r#"(concept :o/note :the app.o/note :as text) (assert (o:1 :o/note "Hi"))"#;
    let milked = [r#"(i:milk :g/label* "Milk")"#];
    let runs = RULES.iter().flat_map(|rule| [(rule, true), (rule, false)]);
    for ((reads, body), by_writer) in runs {
        let case = format!("{reads}, by the writer of the item: {by_writer}");
        let mut ruled = notebook(&operator, &repository).await?;
        ruled.submit(&labels(body)).await?;
        let mut plain = notebook(&operator, &repository).await?;
        plain.submit(&item("i:milk", "Milk")).await?;

        let name = dialog_peer::helpers::unique_name("branch");
        let branch = repository.branch(name).open().perform(&operator).await?;
        let mut new = Notebook::on(operator.clone(), branch)?;
        // It knows the relations, with nothing written.
        assert!(new.check(CONCEPTS).refusals().next().is_none());
        bring(&mut new, &ruled).await?;
        bring(&mut new, &plain).await?;
        new.submit(&item("i:eggs", "Eggs")).await?;
        let none: [&str; 0] = [];
        assert_eq!(label(&mut new, "i:milk").await?, none, "{case}");
        let eggs = label(&mut new, "i:eggs").await?;
        assert_eq!(eggs, [r#"(i:eggs :g/label* "Eggs")"#], "{case}");

        let (one, other) = match by_writer {
            true => (&mut plain, &mut ruled),
            false => (&mut ruled, &mut plain),
        };
        bring(one, &new).await?;
        one.submit(unrelated).await?;
        assert_eq!(label(one, "i:milk").await?, milked, "{case}");
        pull(&mut new, one).await?;
        pull(other, &new).await?;
        pull(one, other).await?;
        for desk in [one, other, &mut new] {
            assert_eq!(label(desk, "i:milk").await?, milked, "{case}: all");
            let eggs = label(desk, "i:eggs").await?;
            assert_eq!(eggs, [r#"(i:eggs :g/label* "Eggs")"#], "{case}: all");
        }
    }
    Ok(())
}

/// A rule that reads what another one filled for a pull fills too: the shelf
/// that came with the title stands, though nothing had labelled it. One that
/// follows a commit made here replaces.
async fn fills_after_another_rule<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let mut desk = notebook(&operator, &repository).await?;
    desk.submit(&labels("(?i :g/title ?title)")).await?;
    let shelves = "(induce {:when #{(?i :g/label ?label)} :assert #{(?i :g/shelf ?label)}})";
    desk.submit(shelves).await?;
    let mut plain = notebook(&operator, &repository).await?;
    plain.submit(&item("i:milk", "Milk")).await?;
    plain.submit(&item("i:eggs", "Eggs")).await?;
    plain.submit(r#"(assert (i:milk :g/shelf "3"))"#).await?;
    pull(&mut desk, &plain).await?;
    let label = label(&mut desk, "i:milk").await?;
    assert_eq!(label, [r#"(i:milk :g/label* "Milk")"#]);
    let milk = "(select (i:milk :g/shelf* ?shelf))";
    assert_eq!(desk.submit(milk).await?.0, [r#"(i:milk :g/shelf* "3")"#]);
    let eggs = "(select (i:eggs :g/shelf* ?shelf))";
    assert_eq!(desk.submit(eggs).await?.0, [r#"(i:eggs :g/shelf* "Eggs")"#]);

    plain.submit(&item("i:rice", "Rice")).await?;
    bring(&mut desk, &plain).await?;
    desk.submit(&item("i:milk", "Oat milk")).await?;
    let shelf = [r#"(i:milk :g/shelf* "Oat milk")"#];
    assert_eq!(desk.submit(milk).await?.0, shelf);
    Ok(())
}

/// What came with the title stands for a rule that also takes something back,
/// and for one that reads the relation it writes without its match ending by
/// that. What is empty is filled.
async fn keeps_what_a_pull_brings_beside_other_writes<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    for body in [
        "(induce {:when #{(?i :g/title ?t)} :retract #{(?i :g/label _)}
            :assert #{(?i :g/label ?t)}})",
        "(induce {:when #{(?i :g/title ?t)} :retract #{(?i :g/shelf _)}
            :assert #{(?i :g/label ?t)}})",
        r#"(induce {:when #{(?i :g/title ?t) (unless (?i :g/label "locked"))}
            :assert #{(?i :g/label ?t)}})"#,
    ] {
        let mut desk = notebook(&operator, &repository).await?;
        desk.submit(body).await?;
        let mut plain = notebook(&operator, &repository).await?;
        plain.submit(&item("i:milk", "Milk")).await?;
        plain.submit(&item("i:eggs", "Eggs")).await?;
        plain
            .submit(r#"(assert (i:milk :g/label "Oat milk")) (assert (i:milk :g/shelf "3"))"#)
            .await?;
        pull(&mut desk, &plain).await?;
        let milk = label(&mut desk, "i:milk").await?;
        assert_eq!(milk, [r#"(i:milk :g/label* "Oat milk")"#], "{body}");
        let shelf = desk.submit("(select (i:milk :g/shelf* ?s))").await?.0;
        assert_eq!(shelf, [r#"(i:milk :g/shelf* "3")"#], "{body}");
        let eggs = label(&mut desk, "i:eggs").await?;
        assert_eq!(eggs, [r#"(i:eggs :g/label* "Eggs")"#], "{body}");
    }
    Ok(())
}

/// What a rule with an `unless` or a trigger writes for a pull came with the
/// pull, for the rule that reads it: the shelf that came stands.
async fn fills_after_a_rule_that_replaces<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    for body in [
        "(induce {:when #{(?i :g/title ?t) (unless (?i :g/label _))} :assert #{(?i :g/label ?t)}})",
        "(induce {:on :g/title :when #{(?i :g/title ?t) (unless (?i :g/label ?t))}
            :assert #{(?i :g/label ?t)}})",
    ] {
        let mut desk = notebook(&operator, &repository).await?;
        desk.submit(body).await?;
        let shelves = "(induce {:when #{(?i :g/label ?label)} :assert #{(?i :g/shelf ?label)}})";
        desk.submit(shelves).await?;
        let mut plain = notebook(&operator, &repository).await?;
        plain.submit(&item("i:milk", "Milk")).await?;
        plain.submit(&item("i:eggs", "Eggs")).await?;
        plain.submit(r#"(assert (i:milk :g/shelf "3"))"#).await?;
        bring(&mut desk, &plain).await?;
        desk.submit(&item("i:rice", "Rice")).await?;
        for (id, title, shelf) in [
            ("i:milk", "Milk", "3"),
            ("i:eggs", "Eggs", "Eggs"),
            ("i:rice", "Rice", "Rice"),
        ] {
            let labelled = label(&mut desk, id).await?;
            assert_eq!(
                labelled,
                [format!(r#"({id} :g/label* "{title}")"#)],
                "{body}"
            );
            let shelved = desk
                .submit(&format!("(select ({id} :g/shelf* ?s))"))
                .await?
                .0;
            assert_eq!(
                shelved,
                [format!(r#"({id} :g/shelf* "{shelf}")"#)],
                "{body}"
            );
        }
    }
    Ok(())
}

/// A commit's own change is followed by a rule after a triggered one, whatever
/// a pull brings beside it: the shelf of the item it renames is written over,
/// and the one that came stands.
async fn follows_its_own_change_beside_a_pull<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let mut desk = notebook(&operator, &repository).await?;
    desk.submit(
        "(induce {:on :g/title :when #{(?i :g/title ?t) (unless (?i :g/label ?t))}
            :assert #{(?i :g/label ?t)}})",
    )
    .await?;
    desk.submit("(induce {:when #{(?i :g/label ?label)} :assert #{(?i :g/shelf ?label)}})")
        .await?;
    desk.submit(&item("i:milk", "Milk")).await?;
    desk.submit(r#"(assert (i:milk :g/shelf "3"))"#).await?;
    let mut plain = notebook(&operator, &repository).await?;
    plain.submit(&item("i:eggs", "Eggs")).await?;
    plain.submit(r#"(assert (i:eggs :g/shelf "4"))"#).await?;
    bring(&mut desk, &plain).await?;
    desk.submit(&item("i:milk", "Oat milk")).await?;
    for (id, shelf) in [("i:milk", "Oat milk"), ("i:eggs", "4")] {
        let shelved = desk
            .submit(&format!("(select ({id} :g/shelf* ?s))"))
            .await?
            .0;
        assert_eq!(shelved, [format!(r#"({id} :g/shelf* "{shelf}")"#)]);
    }
    Ok(())
}

/// A rule that a pull brings fills too, and leaves an edit made in the commit
/// it first runs in.
async fn fills_by_a_rule_a_pull_brings<S: PeerSpace + 'static>(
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
        let mut other = notebook(&operator, &repository).await?;
        other.submit(&labels(body)).await?;
        bring(&mut desk, &other).await?;
        desk.submit(r#"(assert (i:milk :g/label "Oat milk"))"#)
            .await?;
        let milk = label(&mut desk, "i:milk").await?;
        assert_eq!(milk, [r#"(i:milk :g/label* "Oat milk")"#], "{reads}");
        let eggs = label(&mut desk, "i:eggs").await?;
        assert_eq!(eggs, [r#"(i:eggs :g/label* "Eggs")"#], "{reads}");
    }
    Ok(())
}

/// A rule that only takes back does so for what a pull brings, and so does one
/// that ends its match by the fact its deduced one follows from, where nothing
/// it would write is there.
async fn takes_back_for_a_pull<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    for (body, brought) in [
        (
            "(induce {:when #{(?i :g/gone true)} :retract #{(?i :g/title _)}})",
            "(assert (i:milk :g/gone true))",
        ),
        (
            "(induce {:when #{(?i :g/named ?t)} :retract #{(?i :g/title _)}
                :assert #{(?i :g/label ?t)}})",
            "",
        ),
    ] {
        let mut desk = notebook(&operator, &repository).await?;
        desk.submit(body).await?;
        let mut plain = notebook(&operator, &repository).await?;
        plain
            .submit(&format!("{} {brought}", item("i:milk", "Milk")))
            .await?;
        pull(&mut desk, &plain).await?;
        let title = desk.submit("(select (i:milk :g/title* ?t))").await?.0;
        assert!(title.is_empty(), "{body}: {title:?}");
    }
    Ok(())
}

/// A rule that ends its match by what it writes replaces what came with it: it
/// takes the title it read, or reads the label it writes.
async fn replaces_where_it_ends_its_match<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    for (body, title) in [
        (
            "(induce {:when #{(?i :g/title ?t)} :assert #{(?i :g/label ?t)}
                :retract #{(?i :g/title ?t)}})",
            Vec::new(),
        ),
        (
            "(induce {:when #{(?i :g/title ?t) (unless (?i :g/label ?t))}
                :assert #{(?i :g/label ?t)}})",
            vec![r#"(i:milk :g/title* "Milk")"#],
        ),
    ] {
        let mut desk = notebook(&operator, &repository).await?;
        desk.submit(body).await?;
        let mut plain = notebook(&operator, &repository).await?;
        plain
            .submit(r#"(assert (i:milk :g/label "Old")) (assert (i:milk :g/title "Milk"))"#)
            .await?;
        pull(&mut desk, &plain).await?;
        let milk = label(&mut desk, "i:milk").await?;
        assert_eq!(milk, [r#"(i:milk :g/label* "Milk")"#], "{body}");
        let left = desk.submit("(select (i:milk :g/title* ?t))").await?.0;
        assert_eq!(left, title, "{body}");
    }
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
    keeps_an_edit_a_pull_brings:
        it_keeps_an_edit_a_pull_brings_on_a_volatile_branch,
        it_keeps_an_edit_a_pull_brings_on_a_filesystem_branch;
    keeps_a_removal_a_pull_brings:
        it_keeps_a_removal_a_pull_brings_on_a_volatile_branch,
        it_keeps_a_removal_a_pull_brings_on_a_filesystem_branch;
    keeps_a_removal_from_what_another_rule_fills:
        it_keeps_a_removal_from_what_another_rule_fills_on_a_volatile_branch,
        it_keeps_a_removal_from_what_another_rule_fills_on_a_filesystem_branch;
    fills_what_a_pull_left_empty:
        it_fills_what_a_pull_left_empty_on_a_volatile_branch,
        it_fills_what_a_pull_left_empty_on_a_filesystem_branch;
    leaves_an_item_to_who_wrote_it:
        it_leaves_an_item_to_who_wrote_it_on_a_volatile_branch,
        it_leaves_an_item_to_who_wrote_it_on_a_filesystem_branch;
    fills_after_another_rule:
        it_fills_after_another_rule_on_a_volatile_branch,
        it_fills_after_another_rule_on_a_filesystem_branch;
    keeps_what_a_pull_brings_beside_other_writes:
        it_keeps_what_a_pull_brings_beside_other_writes_on_a_volatile_branch,
        it_keeps_what_a_pull_brings_beside_other_writes_on_a_filesystem_branch;
    fills_after_a_rule_that_replaces:
        it_fills_after_a_rule_that_replaces_on_a_volatile_branch,
        it_fills_after_a_rule_that_replaces_on_a_filesystem_branch;
    follows_its_own_change_beside_a_pull:
        it_follows_its_own_change_beside_a_pull_on_a_volatile_branch,
        it_follows_its_own_change_beside_a_pull_on_a_filesystem_branch;
    fills_by_a_rule_a_pull_brings:
        it_fills_by_a_rule_a_pull_brings_on_a_volatile_branch,
        it_fills_by_a_rule_a_pull_brings_on_a_filesystem_branch;
    takes_back_for_a_pull:
        it_takes_back_for_a_pull_on_a_volatile_branch,
        it_takes_back_for_a_pull_on_a_filesystem_branch;
    replaces_where_it_ends_its_match:
        it_replaces_where_it_ends_its_match_on_a_volatile_branch,
        it_replaces_where_it_ends_its_match_on_a_filesystem_branch;
    feeds_itself_and_ends:
        it_feeds_itself_and_ends_on_a_volatile_branch,
        it_feeds_itself_and_ends_on_a_filesystem_branch;
    keeps_an_edit_beside_a_record_by_an_unless:
        it_keeps_an_edit_beside_a_record_by_an_unless_on_a_volatile_branch,
        it_keeps_an_edit_beside_a_record_by_an_unless_on_a_filesystem_branch;
    writes_once_a_record_came:
        it_writes_once_a_record_came_on_a_volatile_branch,
        it_writes_once_a_record_came_on_a_filesystem_branch;
}
