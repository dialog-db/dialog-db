//! The view element: a view mounted by name, on the branch its
//! attributes name, under one element of a page. It draws the branch it
//! names and no other, holds nothing once disconnected, starts again
//! from a snapshot, and waits, mounting nothing, while a part it needs
//! is absent, as an outer view's frame leaves that attribute out.

use anyhow::Result;
use dialog_corpus::Value;
use dialog_html::StringHost;
use dialog_notation::view::mount::{Broadcast, Holes, LevelRow, LevelSnapshot, RowKey};
use dialog_notation::view::places::Places;
use dialog_notation::{Analyzer, Step, compile_with, parse};
use dialog_repository::Branch;
use dialog_view::{Attributes, Library, ViewElement};

#[path = "../../dialog-notation/tests/support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const NOTES: &str = r#"
    (concept (note ?n text: ?text)
      (xyz.note/text of: ?n is: ?text as: :text cardinality: :one))
    (query (note/card ?n is: ?card)
      (note ?n text: ?text)
      (view ?card [:p ?text]))"#;

/// Two branches of one repository, `here` and `there`, each holding
/// `note:1` with its own text.
async fn branches() -> Result<(Notebook, Notebook)> {
    let [mut here, mut there] =
        <[Notebook; 2]>::try_from(Notebook::open_branches(&["here", "there"]).await?)
            .map_err(|_| anyhow::anyhow!("two branches"))?;
    for (notebook, text) in [(&mut here, "here"), (&mut there, "there")] {
        let concept = dialog_notation::read(NOTES)?
            .iter()
            .filter(|form| form.head() == Some("concept"))
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join("\n");
        let (_, diagnostics) = notebook.submit(&concept).await?;
        anyhow::ensure!(diagnostics.is_empty(), "{diagnostics:?}");
        let (_, diagnostics) = notebook
            .submit(&format!(r#"(assert (note note:1 text: "{text}"))"#))
            .await?;
        anyhow::ensure!(diagnostics.is_empty(), "{diagnostics:?}");
    }
    Ok((here, there))
}

fn attributes(branch: Option<&str>) -> Attributes {
    Attributes {
        view: Some("note/card".into()),
        entity: Some("note:1".into()),
        branch: branch.map(Into::into),
        repo: Some("notes".into()),
    }
}

/// Each branch by its name; the repository is the test's one.
fn opener(here: &Notebook, there: &Notebook) -> impl Fn(&str, &str) -> Option<Branch> + use<> {
    let (here, there) = (here.branch.clone(), there.branch.clone());
    move |_repo: &str, name: &str| match name {
        "here" => Some(here.clone()),
        "there" => Some(there.clone()),
        _ => None,
    }
}

fn library() -> Result<Library> {
    Ok(Library::new(NOTES, dialog_html::policies())?)
}

/// The element draws the view it names on the branch it names: `there`'s
/// text, never `here`'s.
#[dialog_common::test]
async fn it_mounts_a_view_by_name_on_its_own_branch() -> Result<()> {
    let (here, there) = branches().await?;
    let mut element = ViewElement::connect(
        &library()?,
        &attributes(Some("there")),
        &opener(&here, &there),
        StringHost::default(),
    )?;
    assert!(element.mounted());
    element.update(&there.operator).await?;
    assert_eq!(element.host().html(), "<p>there</p>");
    Ok(())
}

/// Disconnected, the element gives its host back and lets go of what it
/// held: the token held beside its subscription is gone, and nothing it
/// opened stays laid on the branch. That the subscription released
/// anything on the branch itself is not proven here: a level
/// subscription registers nothing there.
#[dialog_common::test]
async fn it_holds_nothing_once_disconnected() -> Result<()> {
    let (here, there) = branches().await?;
    let laid = there.branch.overlay().revision().sequence;
    let mut element = ViewElement::connect(
        &library()?,
        &attributes(Some("there")),
        &opener(&here, &there),
        StringHost::default(),
    )?;
    element.update(&there.operator).await?;
    let held = element
        .subscription()
        .ok_or_else(|| anyhow::anyhow!("a mounted element holds a subscription"))?;
    assert!(held.upgrade().is_some(), "held while connected");
    let host = element.disconnect();
    assert!(held.upgrade().is_none(), "the subscription is dropped");
    assert_eq!(host.html(), "<p>there</p>", "the host it was given");
    assert_eq!(
        there.branch.overlay().revision().sequence,
        laid,
        "nothing stays laid on the branch"
    );
    Ok(())
}

/// Connected again after the branch moved, a new element starts from a
/// snapshot: it draws what the branch holds now.
#[dialog_common::test]
async fn it_starts_again_from_a_snapshot() -> Result<()> {
    let (here, mut there) = branches().await?;
    let opened = opener(&here, &there);
    let mut element = ViewElement::connect(
        &library()?,
        &attributes(Some("there")),
        &opened,
        StringHost::default(),
    )?;
    element.update(&there.operator).await?;
    drop(element.disconnect());
    let (_, diagnostics) = there
        .submit(r#"(assert (note note:1 text: "there again"))"#)
        .await?;
    anyhow::ensure!(diagnostics.is_empty(), "{diagnostics:?}");
    let mut again = ViewElement::connect(
        &library()?,
        &attributes(Some("there")),
        &opened,
        StringHost::default(),
    )?;
    again.update(&there.operator).await?;
    assert_eq!(again.host().html(), "<p>there again</p>");
    Ok(())
}

/// An outer view whose branch hole has no value leaves the attribute
/// out, and an element without it waits: it mounts nothing, and an
/// update draws nothing.
#[dialog_common::test]
async fn it_waits_while_its_branch_is_absent() -> Result<()> {
    const OUTER: &str = r#"
        (concept (route ?r branch: ?b)
          (xyz.route/branch of: ?r is: ?b as: :text cardinality: :one))
        (query (route/page ?r is: ?page)
          (route ?r branch: ?b)
          (view ?page [:dialog-view {:name "note/card" :entity "note:1" :branch ?b :repo "notes"}]))
        (select (route/page ?r is: ?page))"#;
    let analysis = Analyzer::new()?
        .with_policies(dialog_html::policies())
        .analyze(&parse(OUTER)?);
    let mut plan = None;
    for tree in &analysis.analyzed {
        if let [Step::View(found)] = compile_with(tree, &dialog_html::policies())?.as_slice() {
            plan = Some((**found).clone());
        }
    }
    let places = Places::of(&plan.ok_or_else(|| anyhow::anyhow!("{:?}", analysis.diagnostics))?)?;
    let [chain] = places.chains() else {
        anyhow::bail!("one chain");
    };
    let page = places
        .get(&chain.id, 0)
        .ok_or_else(|| anyhow::anyhow!("the page"))?
        .clone();
    let holes: Holes = page
        .holes
        .iter()
        .map(|hole| (hole.field.clone(), None))
        .collect();
    let frame = vec![Broadcast::Snapshot(LevelSnapshot {
        chain: chain.id.clone(),
        generation: 0,
        lineage: None,
        rows: vec![LevelRow {
            key: RowKey::new([("this", Some(Value::String("r1".into())))]),
            holes,
            children: vec![],
        }],
    })];
    assert_eq!(
        dialog_html::render(places.clone(), frame)?,
        r#"<dialog-view name="note/card" entity="note:1" repo="notes"></dialog-view>"#
    );

    let (here, there) = branches().await?;
    let mut element = ViewElement::connect(
        &library()?,
        &attributes(None),
        &opener(&here, &there),
        StringHost::default(),
    )?;
    assert!(!element.mounted(), "waits for its branch");
    assert!(
        element.subscription().is_none(),
        "and holds no subscription"
    );
    element.update(&there.operator).await?;
    assert_eq!(element.host().html(), "");
    Ok(())
}

/// A view name or an entity that is not one is refused, never read as
/// notation: an attribute is a row's value.
#[dialog_common::test]
async fn it_refuses_a_name_that_is_not_one() -> Result<()> {
    let (here, there) = branches().await?;
    use dialog_view::ElementError;
    let refused = |view: &str, entity: &str| {
        ViewElement::connect(
            &library()?,
            &Attributes {
                view: Some(view.into()),
                entity: Some(entity.into()),
                branch: Some("there".into()),
                repo: Some("notes".into()),
            },
            &opener(&here, &there),
            StringHost::default(),
        )
        .err()
        .ok_or_else(|| anyhow::anyhow!("{view} {entity}: connected"))
    };
    // An injected name is refused as a name, its entity being one.
    let injected = refused("note/card ?n is: ?x)) (assert (note", "note:1")?;
    assert!(
        matches!(&injected, ElementError::Name(name) if name.contains("assert")),
        "{injected:?}"
    );
    let upper = refused("Note/Card", "note:1")?;
    assert!(
        matches!(&upper, ElementError::Name(name) if name == "Note/Card"),
        "{upper:?}"
    );
    let entity = refused("note/card", "not an entity")?;
    assert!(
        matches!(&entity, ElementError::Entity(text) if text == "not an entity"),
        "{entity:?}"
    );
    Ok(())
}

/// A refresh draws only when the branch moved since the last draw: the
/// first draws a snapshot, the next draws nothing, and a refresh after a
/// commit draws it.
#[dialog_common::test]
async fn it_draws_again_once_its_branch_moves() -> Result<()> {
    let (here, mut there) = branches().await?;
    let mut element = ViewElement::connect(
        &library()?,
        &attributes(Some("there")),
        &opener(&here, &there),
        StringHost::default(),
    )?;
    assert!(element.refresh(&there.operator).await?, "a first draw");
    assert!(
        !element.refresh(&there.operator).await?,
        "nothing moved, nothing drawn"
    );
    let (_, diagnostics) = there
        .submit(r#"(assert (note note:1 text: "moved"))"#)
        .await?;
    anyhow::ensure!(diagnostics.is_empty(), "{diagnostics:?}");
    assert!(element.refresh(&there.operator).await?, "the branch moved");
    assert_eq!(element.host().html(), "<p>moved</p>");
    Ok(())
}

/// Following the branch refreshes at each tick the embedder gives, and
/// stops when the ticks do.
#[dialog_common::test]
async fn it_follows_its_branch_until_the_ticks_stop() -> Result<()> {
    let (here, mut there) = branches().await?;
    let mut element = ViewElement::connect(
        &library()?,
        &attributes(Some("there")),
        &opener(&here, &there),
        StringHost::default(),
    )?;
    let (_, diagnostics) = there
        .submit(r#"(assert (note note:1 text: "followed"))"#)
        .await?;
    anyhow::ensure!(diagnostics.is_empty(), "{diagnostics:?}");
    let mut ticks = 0;
    let drawn = element
        .follow(&there.operator, || {
            ticks += 1;
            std::future::ready(ticks <= 3)
        })
        .await?;
    assert_eq!(ticks, 4, "three ticks, and the one that stopped it");
    assert_eq!(drawn, 1, "drawn once: the branch did not move again");
    assert_eq!(element.host().html(), "<p>followed</p>");
    Ok(())
}
