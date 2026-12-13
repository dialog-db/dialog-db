//! A view kept by the engine's level subscriptions, one of each chain's
//! nested fold, said as the mount layer's frames. What a receiver holds
//! after each frame is what a receiver given only the snapshot holds,
//! and a mount applies every frame the engine says.

use anyhow::Result;
use dialog_notation::live::{Live, Watched};
use dialog_notation::view::mount::{Mount, TextLog};
use dialog_notation::{Analyzer, Plan, Step, compile_with, parse};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const PAGED: &str = include_str!("fixtures/paged-query.clj");
const LISTS: &str = include_str!("fixtures/paged-query-lists.clj");

/// A to-do's title, its authors, and two views: the authors under the
/// title, and the authors twice under one `li`, two sibling repeats.
const AUTHORED: &str = r#"
    (concept (todo ?t title: ?title)
      (xyz.todo/title of: ?t is: ?title as: :text cardinality: :one))
    (concept (todo/author ?t name: ?name)
      (xyz.todo/author of: ?t is: ?name as: :text cardinality: :many))
    (query (todo/byline ?t is: ?line)
      (todo ?t title: ?title)
      (todo/author ?t name: ?name)
      (view ?line [:li ?title [:span ?name]]))
    (query (todo/apart ?t is: ?line)
      (todo ?t title: ?title)
      (todo/author ?t name: ?name)
      (view ?line [:li {:title ?title} [:b ?name] [:i ?name]]))"#;

fn plan_of(text: &str) -> Result<Plan> {
    let analysis = Analyzer::new()?
        .with_policies(dialog_html::policies())
        .analyze(&parse(text)?);
    let refused: Vec<String> = analysis
        .diagnostics
        .iter()
        .filter_map(|diagnostic| diagnostic.refusal.as_ref().map(ToString::to_string))
        .collect();
    anyhow::ensure!(refused.is_empty(), "{refused:?}");
    for tree in &analysis.analyzed {
        if let [Step::View(plan)] = compile_with(tree, &dialog_html::policies())?.as_slice() {
            return Ok((**plan).clone());
        }
    }
    Err(anyhow::anyhow!("no query whose answer is markup"))
}

async fn write(notebook: &mut Notebook, text: &str) -> Result<()> {
    let (_, diagnostics) = notebook.submit(text).await?;
    anyhow::ensure!(diagnostics.is_empty(), "{diagnostics:?}");
    Ok(())
}

fn concepts(text: &str) -> Result<String> {
    Ok(dialog_notation::read(text)?
        .iter()
        .filter(|form| form.head() == Some("concept"))
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("\n"))
}

/// A receiver of one watched view: a mount of its chains and the rows
/// it holds, as text.
struct Receiver {
    mount: Mount,
    log: TextLog,
}

impl Receiver {
    fn new(watched: &mut Watched) -> Result<Self> {
        Ok(Self {
            mount: Mount::new(watched.chains()?.to_vec())?,
            log: TextLog::default(),
        })
    }

    /// Apply the frame the view says, and check that a receiver given
    /// only the snapshot holds the same rows. A frame needs no poll: the
    /// patch path stays closed.
    async fn step(&mut self, watched: &mut Watched, notebook: &Notebook) -> Result<String> {
        let frame = watched.frame(&notebook.operator).await?;
        self.log.apply(&self.mount.apply(frame)?)?;
        let mut fresh = Receiver::new(watched)?;
        fresh.log.apply(&fresh.mount.apply(watched.snapshot()?)?)?;
        assert_eq!(fresh.log.render(), self.log.render());
        Ok(self.log.render())
    }
}

async fn authored() -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, &concepts(AUTHORED)?).await?;
    write(&mut notebook, r#"(assert (todo todo:1 title: "Buy milk"))"#).await?;
    for author in ["Bo", "Ann"] {
        write(
            &mut notebook,
            &format!(r#"(assert (todo/author todo:1 name: "{author}"))"#),
        )
        .await?;
    }
    Ok(notebook)
}

/// `[:li ?title [:span ?name]]`: one chain, the to-do and its authors.
/// An author retracted is one row removed, and the title changed is one
/// hole set on the to-do's row, every frame the mount's to apply.
#[dialog_common::test]
async fn it_says_a_repeat_per_author_as_one_chain() -> Result<()> {
    let mut notebook = authored().await?;
    let live = Live::new(notebook.branch.clone());
    let mut watched = live.watch_plan(
        plan_of(&format!("{AUTHORED}\n(select (todo/byline ?t is: ?line))"))?,
        None,
    )?;
    assert_eq!(watched.chains()?.len(), 1);
    let mut receiver = Receiver::new(&mut watched)?;
    assert_eq!(
        receiver.step(&mut watched, &notebook).await?,
        "todo:1 {title: Buy milk}\n  Ann {name: Ann}\n  Bo {name: Bo}\n"
    );
    write(
        &mut notebook,
        r#"(retract (todo/author todo:1 name: "Bo"))"#,
    )
    .await?;
    assert_eq!(
        receiver.step(&mut watched, &notebook).await?,
        "todo:1 {title: Buy milk}\n  Ann {name: Ann}\n"
    );
    write(
        &mut notebook,
        r#"(assert (todo todo:1 title: "Buy oat milk"))"#,
    )
    .await?;
    assert_eq!(
        receiver.step(&mut watched, &notebook).await?,
        "todo:1 {title: Buy oat milk}\n  Ann {name: Ann}\n"
    );
    assert_eq!(
        receiver.log.lines(),
        [
            "insert todo:1",
            "insert todo:1/Ann",
            "insert todo:1/Bo",
            "remove todo:1/Bo",
            "set todo:1",
        ]
    );
    Ok(())
}

/// `[:li {:title ?title} [:b ?name] [:i ?name]]`: two chains, the `i`s
/// hanging from the to-do's. The to-do gone, both chains say their rows
/// went in one frame, and the mount takes the to-do once.
#[dialog_common::test]
async fn it_says_two_sibling_repeats_as_two_chains() -> Result<()> {
    let mut notebook = authored().await?;
    let live = Live::new(notebook.branch.clone());
    let mut watched = live.watch_plan(
        plan_of(&format!("{AUTHORED}\n(select (todo/apart ?t is: ?line))"))?,
        None,
    )?;
    assert_eq!(watched.chains()?.len(), 2);
    let mut receiver = Receiver::new(&mut watched)?;
    assert_eq!(
        receiver.step(&mut watched, &notebook).await?,
        "todo:1 {title: Buy milk}\n  Ann {name: Ann}\n  Bo {name: Bo}\n  Ann {name: Ann}\n  Bo {name: Bo}\n"
    );
    write(
        &mut notebook,
        r#"(retract (todo/author todo:1 name: "Bo"))"#,
    )
    .await?;
    assert_eq!(
        receiver.step(&mut watched, &notebook).await?,
        "todo:1 {title: Buy milk}\n  Ann {name: Ann}\n  Ann {name: Ann}\n"
    );
    write(
        &mut notebook,
        r#"(retract (todo todo:1 title: "Buy milk"))"#,
    )
    .await?;
    assert_eq!(receiver.step(&mut watched, &notebook).await?, "");
    assert_eq!(
        receiver.log.lines().last().map(String::as_str),
        Some("remove todo:1")
    );
    Ok(())
}

/// A commit that lands after the first chain is polled and before the
/// second is: the frame is still one state of the branch. The round's
/// stamps moved, so every chain is polled again, and both chains say the
/// author gone, as a receiver given only the snapshot holds them.
#[dialog_common::test]
async fn it_frames_one_state_when_a_commit_lands_between_two_chains() -> Result<()> {
    let mut notebook = authored().await?;
    let live = Live::new(notebook.branch.clone());
    let mut watched = live.watch_plan(
        plan_of(&format!("{AUTHORED}\n(select (todo/apart ?t is: ?line))"))?,
        None,
    )?;
    let mut receiver = Receiver::new(&mut watched)?;
    receiver.step(&mut watched, &notebook).await?;
    let operator = notebook.operator.clone();
    let mut landed = None;
    let frame = watched
        .frame_between(&operator, async |chain| {
            if chain == 0 && landed.is_none() {
                landed = Some(
                    write(
                        &mut notebook,
                        r#"(retract (todo/author todo:1 name: "Bo"))"#,
                    )
                    .await,
                );
            }
        })
        .await?;
    landed.ok_or_else(|| anyhow::anyhow!("nothing landed"))??;
    receiver.log.apply(&receiver.mount.apply(frame)?)?;
    let mut fresh = Receiver::new(&mut watched)?;
    fresh.log.apply(&fresh.mount.apply(watched.snapshot()?)?)?;
    assert_eq!(fresh.log.render(), receiver.log.render());
    assert_eq!(
        receiver.log.render(),
        "todo:1 {title: Buy milk}\n  Ann {name: Ann}\n  Ann {name: Ann}\n",
        "both chains say Bo gone"
    );
    Ok(())
}

/// A hole its row's key does not settle: the to-do's row shows a list's
/// name, and the list is read beside the to-do and joined to nothing, so
/// one to-do holds one name per list. Data never fails a frame: the row
/// shows the least of the names, on every replica alike, so a second
/// list named after the first changes nothing shown. (Under a shape the
/// same root is refused at the check, `ShapeError::Undetermined`:
/// `tests/determined.rs`.)
#[dialog_common::test]
async fn it_shows_the_least_value_of_a_hole_the_rows_key_does_not_settle() -> Result<()> {
    const CROSSED: &str = r#"
        (concept (todo ?t title: ?title)
          (xyz.todo/title of: ?t is: ?title as: :text cardinality: :one))
        (concept (list ?l name: ?name)
          (xyz.list/name of: ?l is: ?name as: :text cardinality: :one))
        (query (todo/crossed ?t is: ?line)
          (todo ?t title: ?title)
          (list ?l name: ?name)
          (view ?line [:li {:title ?title} ?name]))"#;
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, &concepts(CROSSED)?).await?;
    write(
        &mut notebook,
        r#"(assert (todo todo:1 title: "Buy milk"))
           (assert (list list:1 name: "Errands"))"#,
    )
    .await?;
    let live = Live::new(notebook.branch.clone());
    let mut watched = live.watch_plan(
        plan_of(&format!("{CROSSED}\n(select (todo/crossed ?t is: ?line))"))?,
        None,
    )?;
    let mut receiver = Receiver::new(&mut watched)?;
    assert_eq!(
        receiver.step(&mut watched, &notebook).await?,
        "todo:1 {name: Errands, title: Buy milk}\n"
    );
    write(&mut notebook, r#"(assert (list list:2 name: "Home"))"#).await?;
    assert_eq!(
        receiver.step(&mut watched, &notebook).await?,
        "todo:1 {name: Errands, title: Buy milk}\n",
        "the least name is shown still"
    );
    write(&mut notebook, r#"(assert (list list:3 name: "Chores"))"#).await?;
    assert_eq!(
        receiver.step(&mut watched, &notebook).await?,
        "todo:1 {name: Chores, title: Buy milk}\n",
        "a name less than the shown one is shown in its place"
    );
    Ok(())
}

/// A view watched through frames alone, never polled for patches: the
/// first frame is every chain's snapshot, a commit after it is a batch,
/// and a receiver given only the snapshot holds the same rows.
#[dialog_common::test]
async fn it_frames_a_view_never_polled_for_patches() -> Result<()> {
    let mut notebook = authored().await?;
    let live = Live::new(notebook.branch.clone());
    let mut watched = live.watch_plan(
        plan_of(&format!("{AUTHORED}\n(select (todo/byline ?t is: ?line))"))?,
        None,
    )?;
    let mut receiver = Receiver::new(&mut watched)?;
    let first = watched.frame(&notebook.operator).await?;
    receiver.log.apply(&receiver.mount.apply(first)?)?;
    assert_eq!(
        receiver.log.render(),
        "todo:1 {title: Buy milk}\n  Ann {name: Ann}\n  Bo {name: Bo}\n"
    );
    write(
        &mut notebook,
        r#"(retract (todo/author todo:1 name: "Bo"))"#,
    )
    .await?;
    let batch = watched.frame(&notebook.operator).await?;
    receiver.log.apply(&receiver.mount.apply(batch)?)?;
    let mut fresh = Receiver::new(&mut watched)?;
    fresh.log.apply(&fresh.mount.apply(watched.snapshot()?)?)?;
    assert_eq!(fresh.log.render(), receiver.log.render());
    assert_eq!(
        receiver.log.render(),
        "todo:1 {title: Buy milk}\n  Ann {name: Ann}\n"
    );
    Ok(())
}

/// A view drawn from frames alone opens nothing of the patch path: no
/// rule is laid on the overlay for its layers and no layer is subscribed,
/// until a poll asks for patches; then each layer is.
#[dialog_common::test]
async fn it_opens_the_patch_path_only_when_patches_are_asked_for() -> Result<()> {
    let mut notebook = authored().await?;
    let overlay = notebook.branch.overlay().revision().sequence;
    let live = Live::new(notebook.branch.clone());
    let mut watched = live.watch_plan(
        plan_of(&format!("{AUTHORED}\n(select (todo/byline ?t is: ?line))"))?,
        None,
    )?;
    let mut receiver = Receiver::new(&mut watched)?;
    receiver.log.apply(
        &receiver
            .mount
            .apply(watched.frame(&notebook.operator).await?)?,
    )?;
    write(
        &mut notebook,
        r#"(retract (todo/author todo:1 name: "Bo"))"#,
    )
    .await?;
    receiver.log.apply(
        &receiver
            .mount
            .apply(watched.frame(&notebook.operator).await?)?,
    )?;
    assert_eq!(
        receiver.log.render(),
        "todo:1 {title: Buy milk}\n  Ann {name: Ann}\n"
    );
    assert!(watched.recomputes().is_empty(), "no layer is subscribed");
    assert_eq!(
        notebook.branch.overlay().revision().sequence,
        overlay,
        "no rule is laid for the layers"
    );
    watched.poll(&notebook.operator).await?;
    assert_eq!(watched.recomputes().len(), watched.plan().layers.len());
    Ok(())
}

/// A caller that only ever asks for frames sees a fact written to the
/// branch's overlay, as it sees a commit, and the patch path stays
/// closed throughout: no layer is subscribed, so the patch maintainer,
/// which only a poll feeds, is given nothing.
#[dialog_common::test]
async fn it_shows_an_overlay_write_to_a_caller_of_frames_alone() -> Result<()> {
    let notebook = authored().await?;
    let live = Live::new(notebook.branch.clone());
    let mut watched = live.watch_plan(
        plan_of(&format!("{AUTHORED}\n(select (todo/byline ?t is: ?line))"))?,
        None,
    )?;
    let mut receiver = Receiver::new(&mut watched)?;
    receiver.step(&mut watched, &notebook).await?;
    let todo: dialog_corpus::Entity = "todo:1".parse()?;
    notebook.branch.overlay().assert(
        dialog_query::the!("xyz.todo/author")
            .of(todo)
            .is("Cy".to_string()),
    )?;
    assert_eq!(
        receiver.step(&mut watched, &notebook).await?,
        "todo:1 {title: Buy milk}\n  Ann {name: Ann}\n  Bo {name: Bo}\n  Cy {name: Cy}\n"
    );
    assert!(watched.recomputes().is_empty(), "no layer is subscribed");
    assert!(
        watched.tree().roots.is_empty(),
        "the maintainer holds nothing"
    );
    Ok(())
}

/// A view called for the entity a page is at, `(doc/ui ?d …)` with `?d`
/// the site's: going to another document is another instance of the
/// called view, its row removed and the other's inserted, not the one row
/// given the other's values, which an element reading its state when it
/// is made would show stale; and never a move, its key being another.
#[dialog_common::test]
async fn it_draws_a_view_called_for_another_entity_as_another_row() -> Result<()> {
    const PAGE: &str = r#"
        (concept (site ?s at: ?d)
          (xyz.site/at of: ?s is: ?d as: :entity cardinality: :one))
        (concept (doc ?d title: ?t)
          (xyz.doc/title of: ?d is: ?t as: :text cardinality: :one))
        (query (doc/ui ?d is: ?v)
          (doc ?d title: ?t)
          (view ?v [:article ?t]))
        (query (site/page ?s is: ?p)
          (site ?s at: ?d)
          (doc/ui ?d is: (distinct ?ui))
          (view ?p [:main ?ui]))"#;
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, &concepts(PAGE)?).await?;
    write(
        &mut notebook,
        r#"(assert (doc doc:1 title: "One"))
           (assert (doc doc:2 title: "Two"))
           (assert (site site:1 at: doc:1))"#,
    )
    .await?;
    let live = Live::new(notebook.branch.clone());
    let mut watched = live.watch_plan(
        plan_of(&format!("{PAGE}\n(select (site/page ?s is: ?p))"))?,
        None,
    )?;
    let mut receiver = Receiver::new(&mut watched)?;
    receiver.step(&mut watched, &notebook).await?;
    let before = receiver.log.lines().len();
    write(&mut notebook, r#"(assert (site site:1 at: doc:2))"#).await?;
    let shown = receiver.step(&mut watched, &notebook).await?;
    assert!(shown.contains("Two") && !shown.contains("One"), "{shown}");
    let edits: Vec<&str> = receiver.log.lines()[before..]
        .iter()
        .map(|line| line.split_whitespace().next().unwrap_or_default())
        .collect();
    assert_eq!(
        edits,
        ["remove", "insert"],
        "{:?}",
        &receiver.log.lines()[before..]
    );
    Ok(())
}

/// A notebook's blocks, each at a position of its order, read as the
/// notebook fixture reads them: a position holds one block.
const ORDER_ONE: &str = r#"
    (concept (notebook/blocks ?n key: ?k block: ?b)
      (xyz.example.notebook/?k of: ?n is: ?b as: :entity cardinality: :one by: :position))
    (query (notebook/order-item ?n is: {?k ?item})
      (notebook/blocks ?n key: ?k block: ?b)
      (view ?item [:span {:data-block ?b :data-key ?k}]))"#;

/// The same, a position holding every block put at it: what a
/// concurrent placement needs, as the maintainer decided (2026-12-02):
/// "Concurrent placement should place both blocks".
const ORDER_MANY: &str = r#"
    (concept (notebook/blocks ?n key: ?k block: ?b)
      (xyz.example.notebook/?k of: ?n is: ?b as: :entity cardinality: :many by: :position))
    (query (notebook/order-item ?n is: {?k ?item})
      (notebook/blocks ?n key: ?k block: ?b)
      (view ?item [:span {:data-block ?b :data-key ?k}]))"#;

/// What `notebook` shows of `order`, after it polls.
async fn shown_of(notebook: &Notebook, order: &str) -> Result<String> {
    let live = Live::new(notebook.branch.clone());
    let mut watched = live.watch_plan(
        plan_of(&format!(
            "{order}\n(select (notebook/order-item ?n is: ?item))"
        ))?,
        None,
    )?;
    let mut receiver = Receiver::new(&mut watched)?;
    receiver.step(&mut watched, notebook).await
}

/// `into` pulls `from`.
async fn pull(into: &mut Notebook, from: &Notebook) -> Result<()> {
    into.branch
        .set_upstream(&from.branch)
        .perform(&into.operator)
        .await?;
    into.branch
        .pull(dialog_repository::Download::MinimalRanges)
        .perform(&into.operator)
        .await?;
    Ok(())
}

/// How two replicas, each holding its own block at `N1`, take each
/// other's.
#[derive(Clone, Copy, Debug)]
enum Merging {
    /// `here` pulls `there`, then `there` pulls the merge.
    HereFirst,
    /// `there` pulls `here`, then `here` pulls the merge.
    ThereFirst,
    /// Each pulls the other's own commit, so each merges on its own: a
    /// third branch keeps `here`'s commit for `there` to pull.
    Apart,
}

/// Two replicas each put a different block at `N1` under `order`'s
/// concepts, `block:0` at `N2` too, and take each other's as `sync`
/// says. Each then holds both claims at `N1`.
async fn synced(sync: Merging, order: &str) -> Result<(Notebook, Notebook)> {
    let [here, there, kept] =
        <[Notebook; 3]>::try_from(Notebook::open_branches(&["here", "there", "kept"]).await?)
            .map_err(|_| anyhow::anyhow!("three branches"))?;
    let (mut here, mut there, mut kept) = (here, there, kept);
    write(&mut here, &concepts(order)?).await?;
    write(&mut there, &concepts(order)?).await?;
    write(
        &mut here,
        r#"(assert (notebook/blocks nb:1 key: "N1" block: block:a))
           (assert (notebook/blocks nb:1 key: "N2" block: block:0))"#,
    )
    .await?;
    write(
        &mut there,
        r#"(assert (notebook/blocks nb:1 key: "N1" block: block:b))"#,
    )
    .await?;
    match sync {
        Merging::HereFirst => {
            pull(&mut here, &there).await?;
            pull(&mut there, &here).await?;
        }
        Merging::ThereFirst => {
            pull(&mut there, &here).await?;
            pull(&mut here, &there).await?;
        }
        Merging::Apart => {
            pull(&mut kept, &here).await?;
            pull(&mut here, &there).await?;
            pull(&mut there, &kept).await?;
            // Two merges, each its own replica's.
            anyhow::ensure!(
                here.branch.revision() != there.branch.revision(),
                "each replica merged on its own"
            );
        }
    }
    Ok((here, there))
}

/// Both claims at `N1` are held by `replica`'s cell.
async fn both_held(replica: &mut Notebook) -> Result<()> {
    let (held, _) = replica
        .submit(
            "(concept (notebook/claims ?n key: ?k block: ?b)
               (xyz.example.notebook/?k of: ?n is: ?b as: :entity cardinality: :many by: :position))
             (select (notebook/claims nb:1 key: \"N1\" block: ?b))",
        )
        .await?;
    anyhow::ensure!(held.len() == 2, "both claims held: {held:?}");
    Ok(())
}

/// Two replicas each put a different block at one position and take
/// each other's, one after the other in either order or each merging on
/// its own: both show both blocks, in one order, by position and then by
/// block, the member breaking the tie; a block at a later position stands
/// after them, whatever its name.
#[dialog_common::test]
async fn it_shows_both_blocks_two_replicas_put_at_one_position() -> Result<()> {
    for sync in [Merging::HereFirst, Merging::ThereFirst, Merging::Apart] {
        let (mut here, mut there) = synced(sync, ORDER_MANY).await?;
        let (here_shows, there_shows) = (
            shown_of(&here, ORDER_MANY).await?,
            shown_of(&there, ORDER_MANY).await?,
        );
        assert_eq!(here_shows, there_shows, "one order on both ({sync:?})");
        assert_eq!(
            here_shows,
            concat!(
                "nb:1,N1,block:a {b: block:a, k: N1}\n",
                "nb:1,N1,block:b {b: block:b, k: N1}\n",
                "nb:1,N2,block:0 {b: block:0, k: N2}\n",
            ),
            "{sync:?}"
        );
        both_held(&mut here).await?;
        both_held(&mut there).await?;
    }
    Ok(())
}

/// Read at cardinality one, as the notebook fixture reads a position
/// today, a position two replicas each put a block at shows one of them
/// on both, the one the cell elects, and the other block is in no row:
/// a concurrent placement hides a block. This is why the fixture must
/// read a position as many.
#[dialog_common::test]
async fn it_hides_one_of_two_blocks_at_one_position_read_as_one() -> Result<()> {
    for sync in [Merging::HereFirst, Merging::ThereFirst, Merging::Apart] {
        let (mut here, mut there) = synced(sync, ORDER_ONE).await?;
        let (here_shows, there_shows) = (
            shown_of(&here, ORDER_ONE).await?,
            shown_of(&there, ORDER_ONE).await?,
        );
        assert_eq!(here_shows, there_shows, "one block on both ({sync:?})");
        let at = here_shows
            .lines()
            .filter(|line| line.contains("k: N1"))
            .collect::<Vec<_>>();
        assert_eq!(at.len(), 1, "one row at N1 ({sync:?}): {here_shows}");
        assert!(
            at[0].contains("block:a") ^ at[0].contains("block:b"),
            "one block shown, the other absent ({sync:?}): {here_shows}"
        );
        both_held(&mut here).await?;
        both_held(&mut there).await?;
    }
    Ok(())
}

/// Two replicas each insert a block between the same two neighbours,
/// `block:p` at `N1` and `block:q` at `N2`, with `dialog/position`, and
/// take each other's as `sync` says. The order is `order`'s.
async fn inserted(
    sync: Merging,
    order: &str,
    here_inserts: &str,
    there_inserts: &str,
) -> Result<(Notebook, Notebook)> {
    let [here, there, kept] =
        <[Notebook; 3]>::try_from(Notebook::open_branches(&["here", "there", "kept"]).await?)
            .map_err(|_| anyhow::anyhow!("three branches"))?;
    let (mut here, mut there, mut kept) = (here, there, kept);
    for (replica, block) in [(&mut here, here_inserts), (&mut there, there_inserts)] {
        write(replica, &concepts(order)?).await?;
        write(
            replica,
            r#"(assert (notebook/blocks nb:1 key: "N1" block: block:p))
               (assert (notebook/blocks nb:1 key: "N2" block: block:q))"#,
        )
        .await?;
        write(
            replica,
            &format!(
                r#"(assert (notebook/blocks nb:1 key: ?at block: {block})
                     (dialog/position {block} after: "N1" before: "N2" is: ?at))"#
            ),
        )
        .await?;
    }
    match sync {
        Merging::HereFirst => {
            pull(&mut here, &there).await?;
            pull(&mut there, &here).await?;
        }
        Merging::ThereFirst => {
            pull(&mut there, &here).await?;
            pull(&mut here, &there).await?;
        }
        Merging::Apart => {
            pull(&mut kept, &here).await?;
            pull(&mut here, &there).await?;
            pull(&mut there, &kept).await?;
        }
    }
    Ok((here, there))
}

/// Two replicas insert two different blocks between the same
/// neighbours: each block's position carries a bias from the block, so
/// the two take two keys and both show, between the neighbours, in one
/// order on both replicas, read as one or as many. The same insert made
/// on both converges on one key: the block shows once.
#[dialog_common::test]
async fn it_shows_both_blocks_two_replicas_insert_between_the_same_neighbours() -> Result<()> {
    for order in [ORDER_ONE, ORDER_MANY] {
        for sync in [Merging::HereFirst, Merging::ThereFirst, Merging::Apart] {
            let (here, there) = inserted(sync, order, "block:a", "block:b").await?;
            let (here_shows, there_shows) = (
                shown_of(&here, order).await?,
                shown_of(&there, order).await?,
            );
            assert_eq!(here_shows, there_shows, "one order on both ({sync:?})");
            let blocks: Vec<&str> = here_shows
                .lines()
                .filter_map(|line| line.split("b: ").nth(1)?.split(',').next())
                .collect();
            assert_eq!(blocks.len(), 4, "{here_shows}");
            assert_eq!(
                (blocks[0], blocks[3]),
                ("block:p", "block:q"),
                "between the neighbours ({sync:?}): {here_shows}"
            );
            assert!(
                blocks[1..3].contains(&"block:a") && blocks[1..3].contains(&"block:b"),
                "both inserted blocks ({sync:?}): {here_shows}"
            );

            let (here, there) = inserted(sync, order, "block:a", "block:a").await?;
            let (here_shows, there_shows) = (
                shown_of(&here, order).await?,
                shown_of(&there, order).await?,
            );
            assert_eq!(here_shows, there_shows, "one order on both ({sync:?})");
            assert_eq!(
                here_shows.matches("b: block:a").count(),
                1,
                "the same insert is one row ({sync:?}): {here_shows}"
            );
            assert_eq!(here_shows.lines().count(), 3, "{here_shows}");
        }
    }
    Ok(())
}

/// The paged list: the window moved, the rows it leaves go and the rows
/// it reaches come, each a row of the list's one chain.
#[dialog_common::test]
async fn it_says_a_window_moved_as_rows_that_go_and_come() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, &format!("{PAGED}\n{LISTS}")).await?;
    write(
        &mut notebook,
        r#"
        (assert (todo todo:a title: "a"))
        (assert (todo todo:b title: "b"))
        (assert (todo todo:c title: "c"))
        (assert (todo todo:d title: "d"))
        (assert (window window:1 list: list:todos from: "b" to: "d"))"#,
    )
    .await?;
    let live = Live::new(notebook.branch.clone());
    let mut watched = live.watch_plan(
        plan_of(&format!("{PAGED}\n{LISTS}\n(select (list/page ?w is: ?p))"))?,
        Some(entity("window:1")?),
    )?;
    let mut receiver = Receiver::new(&mut watched)?;
    let shown = receiver.step(&mut watched, &notebook).await?;
    assert_eq!(keys(&shown), ["b", "c"], "{shown}");
    write(
        &mut notebook,
        r#"(assert (window window:1 list: list:todos from: "c" to: "e"))"#,
    )
    .await?;
    let shown = receiver.step(&mut watched, &notebook).await?;
    assert_eq!(keys(&shown), ["c", "d"], "{shown}");
    Ok(())
}

fn entity(uri: &str) -> Result<dialog_corpus::Value> {
    match parse(uri)?.as_slice() {
        [dialog_notation::Syntax::Constant(value)] => Ok(value.clone()),
        other => Err(anyhow::anyhow!("{other:?} is no entity")),
    }
}

/// The order key of each row of the list shown: a row's key is its
/// order key, then its member.
fn keys(shown: &str) -> Vec<String> {
    shown
        .lines()
        .filter_map(|line| line.strip_prefix("  "))
        .filter_map(|row| Some(row.split_once(',')?.0.to_string()))
        .collect()
}

/// The cost of each commit, per chain and level: groups folded and whole
/// evaluations, after the first frame, after the to-do's title changed
/// (its own level alone), and after an author came.
async fn costs(view: &str) -> Result<Vec<Vec<Vec<(usize, usize)>>>> {
    let mut notebook = authored().await?;
    let live = Live::new(notebook.branch.clone());
    let mut watched = live.watch_plan(
        plan_of(&format!("{AUTHORED}\n(select ({view} ?t is: ?line))"))?,
        None,
    )?;
    let mut receiver = Receiver::new(&mut watched)?;
    let mut seen = Vec::new();
    let counted = |watched: &Watched| {
        watched
            .level_counts()
            .iter()
            .map(|chain| {
                chain
                    .iter()
                    .map(|level| (level.refolds, level.recomputes))
                    .collect()
            })
            .collect::<Vec<Vec<_>>>()
    };
    receiver.step(&mut watched, &notebook).await?;
    seen.push(counted(&watched));
    for commit in [
        r#"(assert (todo todo:1 title: "Buy oat milk"))"#,
        r#"(assert (todo/author todo:1 name: "Cy"))"#,
    ] {
        write(&mut notebook, commit).await?;
        receiver.step(&mut watched, &notebook).await?;
        seen.push(counted(&watched));
    }
    Ok(seen)
}

/// Each level is maintained, never evaluated again whole: after the first
/// frame, a commit refolds only the groups it reaches. The title changed
/// refolds the to-do's group and each author's under it, whose rows join
/// the title; an author that came refolds the to-do's group and its own.
#[dialog_common::test]
async fn it_maintains_each_level_without_evaluating_it_whole() -> Result<()> {
    let seen = costs("todo/byline").await?;
    assert_eq!(
        seen,
        [
            vec![vec![(1, 3), (2, 2)]],
            vec![vec![(2, 3), (4, 2)]],
            vec![vec![(3, 3), (5, 2)]],
        ],
        "(groups folded, whole evaluations) per level, after each commit"
    );
    Ok(())
}

/// Two sibling repeats are two chains, and each folds the level they
/// share: every commit, the one that changes the shared level alone
/// included, costs each chain what the one chain of the same rows costs.
#[dialog_common::test]
async fn it_folds_a_shared_level_once_per_sibling_chain() -> Result<()> {
    let one = costs("todo/byline").await?;
    let two = costs("todo/apart").await?;
    for (one, two) in one.iter().zip(&two) {
        assert_eq!(two.len(), 2);
        assert_eq!(&two[0], &one[0]);
        assert_eq!(&two[1], &one[0]);
    }
    Ok(())
}

/// Accounts, one of them retired: `retired-at` is an optional field,
/// which the `span` inside the account's `li` mentions, in its text and
/// in an attribute.
const ACCOUNTS: &str = r#"
    (concept (account ?a name: ?n retired-at: ?r)
      (xyz.account/name of: ?a is: ?n as: :text cardinality: :one)
      (xyz.account/retired-at of: ?a is: ?r as: :text cardinality: :one optional: true))
    (query (account/row ?a is: ?row)
      (account ?a name: ?n retired-at: ?r)
      (view ?row [:li ?n [:span {:title ?r} ?r]]))"#;

/// A view over an optional field keeps the row of an entity that has no
/// value for it: the element that mentions the field is drawn once where
/// it has a value and not at all where it has none, as an element that
/// mentions a `:many` field is drawn once per value.
#[dialog_common::test]
async fn it_keeps_the_row_of_an_absent_optional_field() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, &concepts(ACCOUNTS)?).await?;
    write(
        &mut notebook,
        r#"(assert (account account:ann name: "ann" retired-at: "2026"))
           (assert (account account:bob name: "bob"))"#,
    )
    .await?;
    let live = Live::new(notebook.branch.clone());
    let plan = plan_of(&format!("{ACCOUNTS}\n(select (account/row ?a is: ?row))"))?;
    let mut watched = live.watch_plan(plan.clone(), None)?;
    let mut receiver = Receiver::new(&mut watched)?;
    assert_eq!(
        receiver.step(&mut watched, &notebook).await?,
        "account:ann {n: ann}\n  2026 {r: 2026}\naccount:bob {n: bob}\n"
    );
    // The view rendered once, every layer asked whole, draws the same.
    assert_eq!(
        live.render(&plan, None, &notebook.operator).await?.hiccup(),
        r#"[:li "ann" [:span {:title "2026"} "2026"]] [:li "bob"]"#
    );
    Ok(())
}

/// A view whose read says a value of an optional field draws no row of
/// an entity that has the field absent: an absent value equals no value.
/// A view cannot call a query instead (refused, "a view of one is not
/// built yet"), so this is the read the call
/// `it_matches_no_said_value_to_an_absent_answer_of_a_call` pins in a
/// select stands for.
#[dialog_common::test]
async fn it_draws_no_row_its_read_says_a_value_of_that_is_absent() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, &concepts(ACCOUNTS)?).await?;
    write(
        &mut notebook,
        r#"(assert (account account:ann name: "ann" retired-at: "2026"))
           (assert (account account:bob name: "bob"))"#,
    )
    .await?;
    let live = Live::new(notebook.branch.clone());
    for (year, lines) in [("1999", 0), ("2026", 1)] {
        let text = format!(
            "{ACCOUNTS}\n\
             (query (account/then ?a is: ?row)\n  \
               (account ?a name: ?n retired-at: \"{year}\")\n  \
               (view ?row [:li ?n]))\n\
             (select (account/then ?a is: ?row))"
        );
        let mut watched = live.watch_plan(plan_of(&text)?, None)?;
        let mut receiver = Receiver::new(&mut watched)?;
        let shown = receiver.step(&mut watched, &notebook).await?;
        assert_eq!(shown.lines().count(), lines, "{year}: {shown}");
        assert!(!shown.contains("bob"), "{year}: {shown}");
    }
    Ok(())
}

/// A notebook's blocks, each with a required label and an optional tag:
/// an optional field of an entity a `:many` read reaches.
const BLOCKS: &str = r#"
    (concept (nb ?n block: ?b)
      (xyz.nb/block of: ?n is: ?b as: :entity cardinality: :many))
    (concept (blk ?b label: ?l tag: ?t)
      (xyz.blk/label of: ?b is: ?l as: :text cardinality: :one)
      (xyz.blk/tag of: ?b is: ?t as: :text cardinality: :one optional: true))
    (query (nb/item ?n is: ?item)
      (nb ?n block: ?b)
      (blk ?b label: ?l tag: ?t)
      (view ?item [:span {:data-block ?b :title ?t} ?l]))"#;

/// The blocks of a notebook, each with an optional tag, drawn by a `span`
/// that mentions the tag itself: the block's own outermost element. That
/// element is drawn once where the tag has a value and not at all where
/// it has none, so a block without its tag has no row. Watched while a
/// label and a tag change in one write and a tag is retracted, then a
/// block is added and the tag put back: each block's label and tag stay
/// together, the block whose tag is retracted goes and comes back, and
/// every frame holds what a view watched afresh holds.
#[dialog_common::test]
async fn it_draws_the_row_its_outermost_element_mentions_an_optional_field_of_only_with_it()
-> Result<()> {
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, &concepts(BLOCKS)?).await?;
    write(
        &mut notebook,
        r#"(assert (nb nb:1 block: blk:0))
           (assert (nb nb:1 block: blk:1))
           (assert (nb nb:1 block: blk:2))
           (assert (blk blk:0 label: "L0"))
           (assert (blk blk:1 label: "L1" tag: "x"))
           (assert (blk blk:2 label: "L2" tag: "y"))"#,
    )
    .await?;
    let live = Live::new(notebook.branch.clone());
    let plan = plan_of(&format!("{BLOCKS}\n(select (nb/item ?n is: ?item))"))?;
    let mut watched = live.watch_plan(plan.clone(), None)?;
    let mut receiver = Receiver::new(&mut watched)?;
    let check = async |watched: &mut Watched,
                       receiver: &mut Receiver,
                       notebook: &Notebook|
           -> Result<String> {
        let shown = receiver.step(watched, notebook).await?;
        let mut afresh = live.watch_plan(plan.clone(), None)?;
        let mut other = Receiver::new(&mut afresh)?;
        assert_eq!(other.step(&mut afresh, notebook).await?, shown);
        Ok(shown)
    };
    assert_eq!(
        check(&mut watched, &mut receiver, &notebook).await?,
        "nb:1,blk:1,x {b: blk:1, l: L1, t: x}\n\
         nb:1,blk:2,y {b: blk:2, l: L2, t: y}\n"
    );
    // The view rendered once, every layer asked whole, draws the same.
    assert_eq!(
        live.render(&plan, None, &notebook.operator).await?.hiccup(),
        r#"[:span {:data-block "blk:1" :title "x"} "L1"] [:span {:data-block "blk:2" :title "y"} "L2"]"#
    );
    write(
        &mut notebook,
        r#"(assert (xyz.blk/label of: blk:1 is: "M1" as: :text cardinality: :one))
           (assert (xyz.blk/tag of: blk:2 is: "z" as: :text cardinality: :one))
           (retract (xyz.blk/tag of: blk:1 is: "x" as: :text cardinality: :one))"#,
    )
    .await?;
    assert_eq!(
        check(&mut watched, &mut receiver, &notebook).await?,
        "nb:1,blk:2,z {b: blk:2, l: L2, t: z}\n"
    );
    write(
        &mut notebook,
        r#"(assert (nb nb:1 block: blk:3))
           (assert (blk blk:3 label: "L3" tag: "w"))
           (assert (xyz.blk/tag of: blk:1 is: "x" as: :text cardinality: :one))"#,
    )
    .await?;
    assert_eq!(
        check(&mut watched, &mut receiver, &notebook).await?,
        "nb:1,blk:1,x {b: blk:1, l: M1, t: x}\n\
         nb:1,blk:2,z {b: blk:2, l: L2, t: z}\n\
         nb:1,blk:3,w {b: blk:3, l: L3, t: w}\n"
    );
    Ok(())
}

/// A view of `BLOCKS` whose block is a `li` holding its label and the
/// element `tagged` that mentions the tag.
fn tagged(element: &str) -> String {
    format!(
        "{BLOCKS}\n\
         (query (nb/tagged ?n is: ?item)\n  \
           (nb ?n block: ?b)\n  \
           (blk ?b label: ?l tag: ?t)\n  \
           (view ?item [:li {{:data-block ?b}} ?l {element}]))\n\
         (select (nb/tagged ?n is: ?item))"
    )
}

/// Watches the view `text` of `BLOCKS` over two blocks, `blk:1` tagged
/// `x` and `blk:0` with no tag, while `blk:0` is tagged `y` and the tag
/// retracted again: the frames, each checked against a view watched
/// afresh, and the mount's log.
async fn watched_tags(text: &str) -> Result<(Vec<String>, Vec<String>)> {
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, &concepts(BLOCKS)?).await?;
    write(
        &mut notebook,
        r#"(assert (nb nb:1 block: blk:0))
           (assert (nb nb:1 block: blk:1))
           (assert (blk blk:0 label: "L0"))
           (assert (blk blk:1 label: "L1" tag: "x"))"#,
    )
    .await?;
    let live = Live::new(notebook.branch.clone());
    let plan = plan_of(text)?;
    let mut watched = live.watch_plan(plan.clone(), None)?;
    let mut receiver = Receiver::new(&mut watched)?;
    let tag = r#"(xyz.blk/tag of: blk:0 is: "y" as: :text cardinality: :one)"#;
    let mut frames = Vec::new();
    for write_next in [None, Some("assert"), Some("retract")] {
        if let Some(how) = write_next {
            write(&mut notebook, &format!("({how} {tag})")).await?;
        }
        let shown = receiver.step(&mut watched, &notebook).await?;
        let mut afresh = live.watch_plan(plan.clone(), None)?;
        let mut other = Receiver::new(&mut afresh)?;
        assert_eq!(other.step(&mut afresh, &notebook).await?, shown);
        frames.push(shown);
    }
    Ok((frames, receiver.log.lines().to_vec()))
}

/// A single-valued optional field shown as the text of an element nested
/// in the block's: the block's row stays where the tag is absent, and the
/// nested element is drawn once with the tag and not at all without it.
/// Tagging the block and taking the tag away adds and removes that
/// element alone.
#[dialog_common::test]
async fn it_draws_an_element_whose_text_is_an_optional_field_once_or_not_at_all() -> Result<()> {
    let (frames, log) = watched_tags(&tagged("[:i ?t]")).await?;
    assert_eq!(
        frames,
        [
            "nb:1,blk:0 {b: blk:0, l: L0}\nnb:1,blk:1 {b: blk:1, l: L1}\n  x {t: x}\n",
            "nb:1,blk:0 {b: blk:0, l: L0}\n  y {t: y}\nnb:1,blk:1 {b: blk:1, l: L1}\n  x {t: x}\n",
            "nb:1,blk:0 {b: blk:0, l: L0}\nnb:1,blk:1 {b: blk:1, l: L1}\n  x {t: x}\n",
        ]
    );
    assert_eq!(
        log,
        [
            "insert nb:1,blk:0",
            "insert nb:1,blk:1",
            "insert nb:1,blk:1/x",
            "insert nb:1,blk:0/y",
            "remove nb:1,blk:0/y",
        ]
    );
    Ok(())
}

/// A single-valued optional field written in an attribute of an element
/// nested in the block's: where the tag is absent the whole element is
/// left out, not the attribute alone, and the block's row stays.
#[dialog_common::test]
async fn it_leaves_out_the_element_an_absent_optional_field_is_an_attribute_of() -> Result<()> {
    let (frames, _) = watched_tags(&tagged("[:i {:title ?t}]")).await?;
    assert_eq!(
        frames,
        [
            "nb:1,blk:0 {b: blk:0, l: L0}\nnb:1,blk:1 {b: blk:1, l: L1}\n  x {t: x}\n",
            "nb:1,blk:0 {b: blk:0, l: L0}\n  y {t: y}\nnb:1,blk:1 {b: blk:1, l: L1}\n  x {t: x}\n",
            "nb:1,blk:0 {b: blk:0, l: L0}\nnb:1,blk:1 {b: blk:1, l: L1}\n  x {t: x}\n",
        ]
    );
    Ok(())
}

/// A notebook's blocks, each with notes, an optional `:many` field that
/// may be empty, read in the place `BLOCKS` reads its optional tag. Read
/// as a required `:many` field, a block with no notes matches nothing, as
/// any read of a fact it has none of does.
const NOTED: &str = r#"
    (concept (nb ?n block: ?b)
      (xyz.nb/block of: ?n is: ?b as: :entity cardinality: :many))
    (concept (blk ?b label: ?l note: ?x)
      (xyz.blk/label of: ?b is: ?l as: :text cardinality: :one)
      (xyz.blk/note of: ?b is: ?x as: :text cardinality: :many optional: true))
    (query (nb/noted ?n is: ?item)
      (nb ?n block: ?b)
      (blk ?b label: ?l note: ?x)
      (view ?item [:span {:data-block ?b} ?l [:i ?x]]))"#;

/// A block with no notes keeps its row beside a block that has two, and
/// draws no element that mentions a note: an element that mentions an
/// optional `:many` field is drawn once per value, and an empty field has
/// none. Notes asserted are drawn one per note, and a block whose notes
/// are all retracted keeps its row and draws none again.
#[dialog_common::test]
async fn it_keeps_the_row_of_each_entity_a_many_read_reaches_with_an_empty_many_field() -> Result<()>
{
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, &concepts(NOTED)?).await?;
    write(
        &mut notebook,
        r#"(assert (nb nb:1 block: blk:0))
           (assert (nb nb:1 block: blk:1))
           (assert (xyz.blk/label of: blk:0 is: "L0" as: :text cardinality: :one))
           (assert (blk blk:1 label: "L1" note: "a"))
           (assert (xyz.blk/note of: blk:1 is: "b" as: :text cardinality: :many))"#,
    )
    .await?;
    let live = Live::new(notebook.branch.clone());
    let plan = plan_of(&format!("{NOTED}\n(select (nb/noted ?n is: ?item))"))?;
    let mut watched = live.watch_plan(plan.clone(), None)?;
    let mut receiver = Receiver::new(&mut watched)?;
    assert_eq!(
        receiver.step(&mut watched, &notebook).await?,
        "nb:1,blk:0 {b: blk:0, l: L0}\n\
         nb:1,blk:1 {b: blk:1, l: L1}\n  a {x: a}\n  b {x: b}\n"
    );
    // The view rendered once, every layer asked whole, draws the same.
    assert_eq!(
        live.render(&plan, None, &notebook.operator).await?.hiccup(),
        r#"[:span {:data-block "blk:0"} "L0"] [:span {:data-block "blk:1"} "L1" [:i "a"] [:i "b"]]"#
    );
    write(
        &mut notebook,
        r#"(assert (xyz.blk/note of: blk:0 is: "c" as: :text cardinality: :many))
           (assert (xyz.blk/note of: blk:0 is: "d" as: :text cardinality: :many))"#,
    )
    .await?;
    assert_eq!(
        receiver.step(&mut watched, &notebook).await?,
        "nb:1,blk:0 {b: blk:0, l: L0}\n  c {x: c}\n  d {x: d}\n\
         nb:1,blk:1 {b: blk:1, l: L1}\n  a {x: a}\n  b {x: b}\n"
    );
    write(
        &mut notebook,
        r#"(retract (xyz.blk/note of: blk:1 is: "a" as: :text cardinality: :many))
           (retract (xyz.blk/note of: blk:1 is: "b" as: :text cardinality: :many))"#,
    )
    .await?;
    assert_eq!(
        receiver.step(&mut watched, &notebook).await?,
        "nb:1,blk:0 {b: blk:0, l: L0}\n  c {x: c}\n  d {x: d}\n\
         nb:1,blk:1 {b: blk:1, l: L1}\n"
    );
    Ok(())
}

/// An optional field that comes, goes and comes back between frames:
/// the row stays, and the element that mentions the field is drawn,
/// taken away and drawn again, and a receiver given each frame holds
/// what one given the snapshot holds.
#[dialog_common::test]
async fn it_carries_an_optional_field_absent_and_back_between_frames() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, &concepts(ACCOUNTS)?).await?;
    write(
        &mut notebook,
        r#"(assert (account account:ann name: "ann" retired-at: "2026"))
           (assert (account account:bob name: "bob"))"#,
    )
    .await?;
    let live = Live::new(notebook.branch.clone());
    let mut watched = live.watch_plan(
        plan_of(&format!("{ACCOUNTS}\n(select (account/row ?a is: ?row))"))?,
        None,
    )?;
    let mut receiver = Receiver::new(&mut watched)?;
    let without = "account:ann {n: ann}\n  2026 {r: 2026}\naccount:bob {n: bob}\n";
    let with = "account:ann {n: ann}\n  2026 {r: 2026}\naccount:bob {n: bob}\n  2030 {r: 2030}\n";
    assert_eq!(receiver.step(&mut watched, &notebook).await?, without);
    let retired =
        r#"(xyz.account/retired-at of: account:bob is: "2030" as: :text cardinality: :one)"#;
    write(&mut notebook, &format!("(assert {retired})")).await?;
    assert_eq!(receiver.step(&mut watched, &notebook).await?, with);
    write(&mut notebook, &format!("(retract {retired})")).await?;
    assert_eq!(receiver.step(&mut watched, &notebook).await?, without);
    write(&mut notebook, &format!("(assert {retired})")).await?;
    assert_eq!(receiver.step(&mut watched, &notebook).await?, with);
    Ok(())
}
