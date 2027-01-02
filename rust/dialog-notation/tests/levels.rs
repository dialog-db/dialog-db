//! A view kept by the engine's level subscriptions, one of each chain's
//! nested fold, said as the mount layer's frames. What a receiver holds
//! after each frame is what a receiver given only the snapshot holds,
//! and a mount applies every frame the engine says.

use anyhow::Result;
use dialog_html::{HtmlMount, StringHost};
use dialog_notation::compiler::check;
use dialog_notation::live::Live;
use dialog_notation::view::leveled::Leveled;
use dialog_notation::view::mount::{Mount, TextLog};
use dialog_notation::view::places::Places;
use dialog_notation::view::shape::{ShapeError, Subscription};
use dialog_notation::{Analyzer, Error, Step};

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
    (concept :todo/title :the xyz.todo/title :as text)
    (concept :todo/author :the xyz.todo/author :as text)
    (concept :todo/byline :the xyz.todo/byline :as {:html any})
    (concept :todo/apart :the xyz.todo/apart :as {:html any})
    (view/html (?t :todo/byline ?line)
      (?t :todo/title ?title)
      (?t :todo/author* ?name)
      (?line = [:li ?title ... (distinct [:span ?name])]))
    (view/html (?t :todo/apart ?line)
      (?t :todo/title ?title)
      (?t :todo/author* ?name)
      (?line = [:li {:title ?title} ... (distinct [:b ?name]) ... (distinct [:i ?name])]))"#;

/// The select at the end of `text`, of a view, as the subscription
/// [`Live::watch`] keeps.
fn subscription_of(text: &str) -> Result<Subscription> {
    let analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = check(&analyzer, text);
    let refused: Vec<String> = checked
        .refusals()
        .map(|diagnostic| diagnostic.message.clone())
        .collect();
    anyhow::ensure!(refused.is_empty(), "{refused:?}");
    checked
        .steps()
        .iter()
        .find_map(|step| match step {
            Step::Subscribed(subscription) => Some((**subscription).clone()),
            _ => None,
        })
        .ok_or_else(|| anyhow::anyhow!("no select of a view"))
}

/// The view the select at the end of `text` names, kept on `notebook`'s
/// branch.
fn watched(notebook: &Notebook, text: &str) -> Result<Leveled> {
    Ok(Live::new(notebook.branch.clone()).watch(&subscription_of(text)?)?)
}

async fn write(notebook: &mut Notebook, text: &str) -> Result<()> {
    let (_, diagnostics) = notebook.submit(text).await?;
    anyhow::ensure!(diagnostics.is_empty(), "{diagnostics:?}");
    Ok(())
}

/// A receiver of one watched view: a mount of its chains and the rows
/// it holds, as text.
struct Receiver {
    mount: Mount,
    log: TextLog,
}

impl Receiver {
    fn new(watched: &Leveled) -> Result<Self> {
        Ok(Self {
            mount: Mount::new(watched.chains().to_vec())?,
            log: TextLog::default(),
        })
    }

    /// Apply the frame the view says, and check that a receiver given
    /// only the snapshot holds the same rows.
    async fn step(&mut self, watched: &mut Leveled, notebook: &Notebook) -> Result<String> {
        let frame = watched.poll(&notebook.operator).await?;
        self.log.apply(&self.mount.apply(frame)?)?;
        let mut fresh = Receiver::new(watched)?;
        fresh.log.apply(&fresh.mount.apply(watched.snapshot()?)?)?;
        assert_eq!(fresh.log.render(), self.log.render());
        Ok(self.log.render())
    }
}

async fn authored() -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, AUTHORED).await?;
    write(&mut notebook, r#"(assert (todo:1 :todo/title "Buy milk"))"#).await?;
    for author in ["Bo", "Ann"] {
        write(
            &mut notebook,
            &format!(r#"(assert (todo:1 :todo/author* "{author}"))"#),
        )
        .await?;
    }
    Ok(notebook)
}

/// `[:li ?title ... (distinct [:span ?name])]`: one chain, the to-do and its
/// authors. An author retracted is one row removed, and the title changed
/// is one hole set on the to-do's row, every frame the mount's to apply.
#[dialog_common::test]
async fn it_says_a_repeat_per_author_as_one_chain() -> Result<()> {
    let mut notebook = authored().await?;
    let mut watched = watched(
        &notebook,
        &format!("{AUTHORED}\n(select (?t :todo/byline {{:html ?line}}))"),
    )?;
    assert_eq!(watched.chains().len(), 1);
    let mut receiver = Receiver::new(&watched)?;
    assert_eq!(
        receiver.step(&mut watched, &notebook).await?,
        "todo:1 {title: Buy milk}\n  Ann {name: Ann}\n  Bo {name: Bo}\n"
    );
    write(&mut notebook, r#"(retract (todo:1 :todo/author* "Bo"))"#).await?;
    assert_eq!(
        receiver.step(&mut watched, &notebook).await?,
        "todo:1 {title: Buy milk}\n  Ann {name: Ann}\n"
    );
    write(
        &mut notebook,
        r#"(assert (todo:1 :todo/title "Buy oat milk"))"#,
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

/// `[:li {:title ?title} ... (distinct [:b ?name]) ... (distinct [:i ?name])]`: two
/// chains, the `i`s hanging from the to-do's. The to-do gone, both chains
/// say their rows went in one frame, and the mount takes the to-do once.
#[dialog_common::test]
async fn it_says_two_sibling_repeats_as_two_chains() -> Result<()> {
    let mut notebook = authored().await?;
    let mut watched = watched(
        &notebook,
        &format!("{AUTHORED}\n(select (?t :todo/apart {{:html ?line}}))"),
    )?;
    assert_eq!(watched.chains().len(), 2);
    let mut receiver = Receiver::new(&watched)?;
    assert_eq!(
        receiver.step(&mut watched, &notebook).await?,
        "todo:1 {title: Buy milk}\n  Ann {name: Ann}\n  Bo {name: Bo}\n  Ann {name: Ann}\n  Bo {name: Bo}\n"
    );
    write(&mut notebook, r#"(retract (todo:1 :todo/author* "Bo"))"#).await?;
    assert_eq!(
        receiver.step(&mut watched, &notebook).await?,
        "todo:1 {title: Buy milk}\n  Ann {name: Ann}\n  Ann {name: Ann}\n"
    );
    write(
        &mut notebook,
        r#"(retract (todo:1 :todo/title "Buy milk"))"#,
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
    let mut watched = watched(
        &notebook,
        &format!("{AUTHORED}\n(select (?t :todo/apart {{:html ?line}}))"),
    )?;
    let mut receiver = Receiver::new(&watched)?;
    receiver.step(&mut watched, &notebook).await?;
    let operator = notebook.operator.clone();
    let mut landed = None;
    let frame = watched
        .poll_between(&operator, async |chain| {
            if chain == 0 && landed.is_none() {
                landed =
                    Some(write(&mut notebook, r#"(retract (todo:1 :todo/author* "Bo"))"#).await);
            }
        })
        .await?;
    landed.ok_or_else(|| anyhow::anyhow!("nothing landed"))??;
    receiver.log.apply(&receiver.mount.apply(frame)?)?;
    let mut fresh = Receiver::new(&watched)?;
    fresh.log.apply(&fresh.mount.apply(watched.snapshot()?)?)?;
    assert_eq!(fresh.log.render(), receiver.log.render());
    assert_eq!(
        receiver.log.render(),
        "todo:1 {title: Buy milk}\n  Ann {name: Ann}\n  Ann {name: Ann}\n",
        "both chains say Bo gone"
    );
    Ok(())
}

/// A row that comes and goes in two commits during one poll, and one a frame
/// adds before a snapshot that does not hold it: the page holds neither, and
/// goes on (#2464).
#[dialog_common::test]
async fn it_shows_no_row_that_came_and_went_within_a_frame() -> Result<()> {
    let mut notebook = authored().await?;
    let mut watched = watched(
        &notebook,
        &format!("{AUTHORED}\n(select (?t :todo/apart {{:html ?line}}))"),
    )?;
    let mut receiver = Receiver::new(&watched)?;
    let before = receiver.step(&mut watched, &notebook).await?;
    let comes = r#"(assert (todo:1 :todo/author* "Cy"))"#;
    let goes = r#"(retract (todo:1 :todo/author* "Cy"))"#;

    write(&mut notebook, comes).await?;
    let operator = notebook.operator.clone();
    let mut landed = None;
    let frame = watched
        .poll_between(&operator, async |chain| {
            if chain == 0 && landed.is_none() {
                landed = Some(write(&mut notebook, goes).await);
            }
        })
        .await?;
    landed.ok_or_else(|| anyhow::anyhow!("nothing landed"))??;
    receiver.log.apply(&receiver.mount.apply(frame)?)?;
    assert_eq!(receiver.log.render(), before);

    write(&mut notebook, comes).await?;
    let mut frame = watched.poll(&operator).await?;
    write(&mut notebook, goes).await?;
    watched.poll(&operator).await?;
    frame.extend(watched.snapshot()?);
    receiver.log.apply(&receiver.mount.apply(frame)?)?;
    assert_eq!(receiver.log.render(), before);

    write(&mut notebook, comes).await?;
    let after = receiver.step(&mut watched, &notebook).await?;
    assert_eq!(after.matches("Cy {name: Cy}").count(), 2);
    Ok(())
}

/// A hole its row's key does not settle: the to-do's row shows a list's
/// name, and the list is read beside the to-do and joined to nothing, so
/// one to-do would hold one name per list. Data never fails a frame:
/// such a view is refused at the check, naming the hole, so nothing
/// accepted can meet it when it runs, and no shape is kept.
///
/// CHANGED: the plan path accepted it and showed the least of the names
/// on every replica; that path is gone, and a shape refuses the same
/// root at the check, `ShapeError::Undetermined`.
#[dialog_common::test]
fn it_refuses_a_hole_the_rows_key_does_not_settle() -> Result<()> {
    const CROSSED: &str = r#"
        (concept :todo/title :the xyz.todo/title :as text)
        (concept :list/name :the xyz.list/name :as text)
        (concept :todo/crossed :the xyz.todo/crossed :as {:html any})
        (view/html (?t :todo/crossed ?line)
          (?t :todo/title ?title)
          (?l :list/name ?name)
          (?line = [:li {:title ?title} ?name]))"#;
    let analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = check(&analyzer, CROSSED);
    let refused = checked
        .refusals()
        .find_map(|diagnostic| diagnostic.refusal.clone());
    assert!(
        matches!(&refused, Some(Error::Shape(ShapeError::Undetermined(hole))) if hole == "name"),
        "{refused:?}"
    );
    Ok(())
}

/// A view watched through frames: the first frame is every chain's
/// snapshot, a commit after it is a batch, and a receiver given only the
/// snapshot holds the same rows.
#[dialog_common::test]
async fn it_frames_a_view_as_a_snapshot_then_batches() -> Result<()> {
    let mut notebook = authored().await?;
    let mut watched = watched(
        &notebook,
        &format!("{AUTHORED}\n(select (?t :todo/byline {{:html ?line}}))"),
    )?;
    let mut receiver = Receiver::new(&watched)?;
    let first = watched.poll(&notebook.operator).await?;
    receiver.log.apply(&receiver.mount.apply(first)?)?;
    assert_eq!(
        receiver.log.render(),
        "todo:1 {title: Buy milk}\n  Ann {name: Ann}\n  Bo {name: Bo}\n"
    );
    write(&mut notebook, r#"(retract (todo:1 :todo/author* "Bo"))"#).await?;
    let batch = watched.poll(&notebook.operator).await?;
    receiver.log.apply(&receiver.mount.apply(batch)?)?;
    let mut fresh = Receiver::new(&watched)?;
    fresh.log.apply(&fresh.mount.apply(watched.snapshot()?)?)?;
    assert_eq!(fresh.log.render(), receiver.log.render());
    assert_eq!(
        receiver.log.render(),
        "todo:1 {title: Buy milk}\n  Ann {name: Ann}\n"
    );
    Ok(())
}

/// A view kept by its frames lays no rule on the overlay: its levels are
/// the engine's subscriptions of its chains, and nothing else.
#[dialog_common::test]
async fn it_lays_no_rule_on_the_overlay_to_keep_a_view() -> Result<()> {
    let mut notebook = authored().await?;
    let overlay = notebook.branch.overlay().revision().sequence;
    let mut watched = watched(
        &notebook,
        &format!("{AUTHORED}\n(select (?t :todo/byline {{:html ?line}}))"),
    )?;
    let mut receiver = Receiver::new(&watched)?;
    receiver.step(&mut watched, &notebook).await?;
    write(&mut notebook, r#"(retract (todo:1 :todo/author* "Bo"))"#).await?;
    assert_eq!(
        receiver.step(&mut watched, &notebook).await?,
        "todo:1 {title: Buy milk}\n  Ann {name: Ann}\n"
    );
    assert_eq!(
        notebook.branch.overlay().revision().sequence,
        overlay,
        "no rule is laid for the view"
    );
    Ok(())
}

/// A fact written to the branch's overlay, the session's, is seen in the
/// next frame, as a commit is, by a view whose premise reads every layer,
/// `:in _`.
#[dialog_common::test]
async fn it_shows_an_overlay_write_in_the_next_frame() -> Result<()> {
    let notebook = authored().await?;
    let mut watched = watched(
        &notebook,
        &format!(
            "{}\n(select (?t :todo/byline {{:html ?line}}))",
            AUTHORED.replace("author* ?name)", "author* ?name :in _)")
        ),
    )?;
    let mut receiver = Receiver::new(&watched)?;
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
    Ok(())
}

/// A view a page reads for the entity the page is at, `(?d :doc/ui …)`
/// with `?d` the site's. `:site/at` is one a subject, so `?d` is
/// determined by the site, and the page's root is one row a site:
/// "The root is one per subject: its identity is the subject"
/// (`design/views/differential-subscriptions.md` §3.1). Going to another
/// document is then a `set` of that row's holes, the same elements
/// kept, not a remove of one instance and an insert of another. What
/// that keeps of the document left, typed text in a focused input, is
/// `dialog-html`'s browser test
/// `it_keeps_what_was_typed_for_one_document_when_the_site_goes_to_another`
/// (a spec question of 2026-12-13).
#[dialog_common::test]
async fn it_sets_the_page_of_a_site_gone_to_another_document() -> Result<()> {
    const PAGE: &str = r#"
        (concept :site/at :the xyz.site/at :as entity)
        (concept :doc/title :the xyz.doc/title :as text)
        (concept :doc/ui :the xyz.doc/ui :as {:html any})
        (concept :site/page :the xyz.site/page :as {:html any})
        (view/html (?d :doc/ui ?v)
          (?d :doc/title ?t)
          (?v = [:article ?t]))
        (view/html (?s :site/page ?p)
          (?s :site/at ?d)
          (?d :doc/ui {:html ?ui})
          (?p = [:main ?ui]))"#;
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, PAGE).await?;
    write(
        &mut notebook,
        r#"(assert (doc:1 :doc/title "One"))
           (assert (doc:2 :doc/title "Two"))
           (assert (site:1 :site/at doc:1))"#,
    )
    .await?;
    let mut watched = watched(
        &notebook,
        &format!("{PAGE}\n(select (?s :site/page {{:html ?p}}))"),
    )?;
    let mut receiver = Receiver::new(&watched)?;
    receiver.step(&mut watched, &notebook).await?;
    let before = receiver.log.lines().len();
    write(&mut notebook, r#"(assert (site:1 :site/at doc:2))"#).await?;
    let shown = receiver.step(&mut watched, &notebook).await?;
    assert!(shown.contains("Two") && !shown.contains("One"), "{shown}");
    let edits: Vec<&str> = receiver.log.lines()[before..]
        .iter()
        .map(|line| line.split_whitespace().next().unwrap_or_default())
        .collect();
    assert_eq!(edits, ["set"], "{:?}", &receiver.log.lines()[before..]);
    Ok(())
}

/// A notebook's blocks, each at a position of its order, a position
/// holding every block put at it: what a concurrent placement needs, as
/// the maintainer decided (2026-12-02): "Concurrent placement should
/// place both blocks". A block is inserted between two positions at
/// one `position` makes.
const ORDER: &str = r#"
    (concept :notebook/name :the xyz.example.notebook/name :as text)
    (concept :notebook/blocks :the xyz.example.notebook :as {position entity})
    (concept :notebook/insert :the xyz.example.notebook/insert
      :as {:notebook entity :block entity :after text :before text})
    (induce {:when   #{(_ :notebook/insert! {:notebook ?n :block ?b :after ?lo :before ?hi})
                       ({:member ?b :after ?lo :before ?hi} position ?at)}
             :assert #{(?n :notebook/blocks* {?at ?b})}})
    (concept :notebook/order :the xyz.example.notebook/order :as {:html any})
    (view/html (?n :notebook/order ?h)
      (?n :notebook/name _)
      (?n :notebook/blocks* {?k ?b})
      (?h = [:div ... (list [:span {:data-block ?b :data-key ?k}] :by ?k)]))"#;

/// What `notebook` shows of the notebook's order after it polls, drawn
/// as HTML, in the order its rows stand.
async fn shown_of(notebook: &Notebook) -> Result<String> {
    let subscription = subscription_of(&format!(
        "{ORDER}\n(select (?n :notebook/order {{:html ?h}}))"
    ))?;
    let mut watched = Live::new(notebook.branch.clone()).watch(&subscription)?;
    let mut mount = Mount::new(watched.chains().to_vec())?;
    let mut html = HtmlMount::new(
        StringHost::default(),
        Places::shaped(&subscription.shaped, &dialog_html::policies())?,
    )?;
    html.apply(&mount.apply(watched.poll(&notebook.operator).await?)?)?;
    Ok(html.host().html())
}

/// The value of each `name` attribute in `html`, in order.
fn attribute(html: &str, name: &str) -> Vec<String> {
    let marker = format!(" {name}=\"");
    html.match_indices(&marker)
        .filter_map(|(at, _)| {
            let rest = &html[at + marker.len()..];
            rest.find('"').map(|end| rest[..end].to_string())
        })
        .collect()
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

/// `here` and `there` take each other's commits as `sync` says, `kept`
/// keeping `here`'s for `Apart`.
async fn merged(
    sync: Merging,
    here: &mut Notebook,
    there: &mut Notebook,
    kept: &mut Notebook,
) -> Result<()> {
    match sync {
        Merging::HereFirst => {
            pull(here, there).await?;
            pull(there, here).await?;
        }
        Merging::ThereFirst => {
            pull(there, here).await?;
            pull(here, there).await?;
        }
        Merging::Apart => {
            pull(kept, here).await?;
            pull(here, there).await?;
            pull(there, kept).await?;
        }
    }
    Ok(())
}

/// Three replicas of one notebook, the order declared and named on the
/// first two.
async fn replicas() -> Result<(Notebook, Notebook, Notebook)> {
    let [here, there, kept] =
        <[Notebook; 3]>::try_from(Notebook::open_branches(&["here", "there", "kept"]).await?)
            .map_err(|_| anyhow::anyhow!("three branches"))?;
    let (mut here, mut there) = (here, there);
    for replica in [&mut here, &mut there] {
        write(replica, ORDER).await?;
        write(replica, r#"(assert (nb:1 :notebook/name "Notes"))"#).await?;
    }
    Ok((here, there, kept))
}

/// Two replicas each put a different block at `N1`, `block:0` at `N2`
/// too, and take each other's as `sync` says. Each then holds both
/// claims at `N1`.
async fn synced(sync: Merging) -> Result<(Notebook, Notebook)> {
    let (mut here, mut there, mut kept) = replicas().await?;
    write(
        &mut here,
        r#"(assert (nb:1 :notebook/blocks* {"N1" block:a}))
           (assert (nb:1 :notebook/blocks* {"N2" block:0}))"#,
    )
    .await?;
    write(
        &mut there,
        r#"(assert (nb:1 :notebook/blocks* {"N1" block:b}))"#,
    )
    .await?;
    merged(sync, &mut here, &mut there, &mut kept).await?;
    if let Merging::Apart = sync {
        // Two merges, each its own replica's.
        anyhow::ensure!(
            here.branch.revision() != there.branch.revision(),
            "each replica merged on its own"
        );
    }
    Ok((here, there))
}

/// Both claims at `N1` are held by `replica`'s cell.
async fn both_held(replica: &mut Notebook) -> Result<()> {
    let (held, _) = replica
        .submit(r#"(select (nb:1 :notebook/blocks* {"N1" ?b}))"#)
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
        let (mut here, mut there) = synced(sync).await?;
        let (here_shows, there_shows) = (shown_of(&here).await?, shown_of(&there).await?);
        assert_eq!(here_shows, there_shows, "one order on both ({sync:?})");
        assert_eq!(
            here_shows,
            concat!(
                "<div>",
                r#"<span data-block="block:a" data-key="N1"></span>"#,
                r#"<span data-block="block:b" data-key="N1"></span>"#,
                r#"<span data-block="block:0" data-key="N2"></span>"#,
                "</div>",
            ),
            "{sync:?}"
        );
        both_held(&mut here).await?;
        both_held(&mut there).await?;
    }
    Ok(())
}

/// A position read as one block, which a concurrent placement would make
/// hide one of two blocks two replicas put at it, is refused where it is
/// declared: a positional relation is starred, so a notebook's order
/// reads a position as many.
///
/// CHANGED: the plan path read a position at cardinality one and showed
/// one block of two on both replicas. The agreed spelling of a positional
/// relation without `*` is refused, `Error::UnstarredPosition`, so no
/// view can read a position as one (`tests/positional.rs`,
/// `it_refuses_a_positional_relation_without_a_star`).
#[dialog_common::test]
fn it_refuses_a_position_read_as_one_block() -> Result<()> {
    let one = ORDER.replace(":notebook/blocks*", ":notebook/blocks");
    let analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = check(&analyzer, &one);
    let refused = checked
        .refusals()
        .find_map(|diagnostic| diagnostic.refusal.clone());
    assert!(
        matches!(&refused, Some(Error::UnstarredPosition(_, starred)) if starred == ":notebook/blocks*"),
        "{refused:?}"
    );
    Ok(())
}

/// Two replicas each insert a block between the same two neighbours,
/// `block:p` at `N1` and `block:q` at `N2`, with `position`, and
/// take each other's as `sync` says.
async fn inserted(
    sync: Merging,
    here_inserts: &str,
    there_inserts: &str,
) -> Result<(Notebook, Notebook)> {
    let (mut here, mut there, mut kept) = replicas().await?;
    for (replica, block) in [(&mut here, here_inserts), (&mut there, there_inserts)] {
        write(
            replica,
            r#"(assert (nb:1 :notebook/blocks* {"N1" block:p}))
               (assert (nb:1 :notebook/blocks* {"N2" block:q}))"#,
        )
        .await?;
        write(
            replica,
            &format!(
                r#"(:notebook/insert! {{:notebook nb:1 :block {block} :after "N1" :before "N2"}})"#
            ),
        )
        .await?;
    }
    merged(sync, &mut here, &mut there, &mut kept).await?;
    Ok((here, there))
}

/// Two replicas insert two different blocks between the same
/// neighbours: each block's position carries a bias from the block, so
/// the two take two positions and both show, between the neighbours, in
/// one order on both replicas. The same insert made on both converges on
/// one position: the block shows once.
#[dialog_common::test]
async fn it_shows_both_blocks_two_replicas_insert_between_the_same_neighbours() -> Result<()> {
    for sync in [Merging::HereFirst, Merging::ThereFirst, Merging::Apart] {
        let (here, there) = inserted(sync, "block:a", "block:b").await?;
        let (here_shows, there_shows) = (shown_of(&here).await?, shown_of(&there).await?);
        assert_eq!(here_shows, there_shows, "one order on both ({sync:?})");
        let blocks = attribute(&here_shows, "data-block");
        assert_eq!(blocks.len(), 4, "{here_shows}");
        assert_eq!(
            (blocks[0].as_str(), blocks[3].as_str()),
            ("block:p", "block:q"),
            "between the neighbours ({sync:?}): {here_shows}"
        );
        assert!(
            blocks[1..3].contains(&"block:a".to_string())
                && blocks[1..3].contains(&"block:b".to_string()),
            "both inserted blocks ({sync:?}): {here_shows}"
        );

        let (here, there) = inserted(sync, "block:a", "block:a").await?;
        let (here_shows, there_shows) = (shown_of(&here).await?, shown_of(&there).await?);
        assert_eq!(here_shows, there_shows, "one order on both ({sync:?})");
        let blocks = attribute(&here_shows, "data-block");
        assert_eq!(
            blocks.iter().filter(|block| *block == "block:a").count(),
            1,
            "the same insert is one row ({sync:?}): {here_shows}"
        );
        assert_eq!(blocks.len(), 3, "{here_shows}");
    }
    Ok(())
}

/// The paged list: the window moved, the rows it leaves go and the rows
/// it reaches come, each a row of the list's one chain, and the rows
/// stand in the order of their keys.
#[dialog_common::test]
async fn it_says_a_window_moved_as_rows_that_go_and_come() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, &format!("{PAGED}\n{LISTS}")).await?;
    write(
        &mut notebook,
        r#"
        (assert (todo:a :todo/title "a"))
        (assert (todo:b :todo/title "b"))
        (assert (todo:c :todo/title "c"))
        (assert (todo:d :todo/title "d"))
        (assert (window:1 :window/list list:todos :in :session)) (assert (window:1 :window/from "b" :in :session)) (assert (window:1 :window/to "d" :in :session))"#,
    )
    .await?;
    let subscription = subscription_of(&format!(
        "{PAGED}\n{LISTS}\n(select (window:1 :list/page {{:html ?p}}))"
    ))?;
    let mut watched = Live::new(notebook.branch.clone()).watch(&subscription)?;
    let mut receiver = Receiver::new(&watched)?;
    let mut html = HtmlMount::new(
        StringHost::default(),
        Places::shaped(&subscription.shaped, &dialog_html::policies())?,
    )?;
    let mut step = async |watched: &mut Leveled, notebook: &Notebook| -> Result<Vec<String>> {
        let edits = receiver
            .mount
            .apply(watched.poll(&notebook.operator).await?)?;
        receiver.log.apply(&edits)?;
        html.apply(&edits)?;
        Ok(attribute(&html.host().html(), "data-key"))
    };
    let shown = step(&mut watched, &notebook).await?;
    assert_eq!(shown, ["b", "c"]);
    write(
        &mut notebook,
        r#"(assert (window:1 :window/list list:todos :in :session)) (assert (window:1 :window/from "c" :in :session)) (assert (window:1 :window/to "e" :in :session))"#,
    )
    .await?;
    let shown = step(&mut watched, &notebook).await?;
    assert_eq!(shown, ["c", "d"]);
    Ok(())
}

/// The cost of each commit, per chain and level: groups folded and whole
/// evaluations, after the first frame, after the to-do's title changed
/// (its own level alone), and after an author came.
async fn costs(view: &str) -> Result<Vec<Vec<Vec<(usize, usize)>>>> {
    let mut notebook = authored().await?;
    let mut watched = watched(
        &notebook,
        &format!("{AUTHORED}\n(select (?t {view} {{:html ?line}}))"),
    )?;
    let mut receiver = Receiver::new(&watched)?;
    let mut seen = Vec::new();
    let counted = |watched: &Leveled| {
        watched
            .counts()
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
        r#"(assert (todo:1 :todo/title "Buy oat milk"))"#,
        r#"(assert (todo:1 :todo/author* "Cy"))"#,
    ] {
        write(&mut notebook, commit).await?;
        receiver.step(&mut watched, &notebook).await?;
        seen.push(counted(&watched));
    }
    Ok(seen)
}

/// Each level is maintained, never evaluated again whole: after the first
/// frame, a commit refolds only the groups it reaches. The title changed
/// refolds the to-do's group alone, the authors' rows not holding the
/// title; an author that came refolds its own group alone. The innermost
/// level's groups and rows are one query, evaluated once.
#[dialog_common::test]
async fn it_maintains_each_level_without_evaluating_it_whole() -> Result<()> {
    let seen = costs(":todo/byline").await?;
    assert_eq!(
        seen,
        [
            vec![vec![(1, 2), (2, 1)]],
            vec![vec![(2, 2), (2, 1)]],
            vec![vec![(2, 2), (3, 1)]],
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
    let one = costs(":todo/byline").await?;
    let two = costs(":todo/apart").await?;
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
    (concept :account/name :the xyz.account/name :as text)
    (concept :account/retired-at :the xyz.account/retired-at :as text)
    (concept :account/row :the xyz.account/row :as {:html any})
    (view/html (?a :account/row ?row)
      (?a :account/name ?n :account/retired-at (option ?r))
      (?row = [:li ?n (option [:span {:title ?r} ?r])]))"#;

/// Two accounts, `ann` retired in 2026 and `bob` not.
async fn accounts() -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, ACCOUNTS).await?;
    write(
        &mut notebook,
        r#"(assert (account:ann :account/name "ann" :account/retired-at "2026"))
           (assert (account:bob :account/name "bob"))"#,
    )
    .await?;
    Ok(notebook)
}

/// The select `text` of a view drawn once as HTML, every chain read
/// whole.
async fn drawn_once(notebook: &Notebook, text: &str) -> Result<String> {
    let (places, frame) = Live::new(notebook.branch.clone())
        .once(
            &subscription_of(text)?,
            &dialog_html::policies(),
            &notebook.operator,
        )
        .await?;
    Ok(dialog_html::render(places, frame)?)
}

/// A view over an optional field keeps the row of an entity that has no
/// value for it: the element that mentions the field is drawn once where
/// it has a value and not at all where it has none.
#[dialog_common::test]
async fn it_keeps_the_row_of_an_absent_optional_field() -> Result<()> {
    let notebook = accounts().await?;
    let select = format!("{ACCOUNTS}\n(select (?a :account/row {{:html ?row}}))");
    let mut watched = watched(&notebook, &select)?;
    let mut receiver = Receiver::new(&watched)?;
    assert_eq!(
        receiver.step(&mut watched, &notebook).await?,
        "account:ann {n: ann}\n   {r: 2026}\naccount:bob {n: bob}\n"
    );
    // The view drawn once, every chain read whole, draws the same.
    assert_eq!(
        drawn_once(&notebook, &select).await?,
        r#"<li>ann<span title="2026">2026</span></li><li>bob</li>"#
    );
    Ok(())
}

/// A view whose read says a value of an optional field draws no row of
/// an entity that has the field absent: an absent value equals no value.
#[dialog_common::test]
async fn it_draws_no_row_its_read_says_a_value_of_that_is_absent() -> Result<()> {
    let notebook = accounts().await?;
    for (year, lines) in [("1999", 0), ("2026", 1)] {
        let text = format!(
            "{ACCOUNTS}\n\
             (concept :account/then :the xyz.account/then :as {{:html any}})\n\
             (view/html (?a :account/then ?row)\n  \
               (?a :account/name ?n :account/retired-at \"{year}\")\n  \
               (?row = [:li ?n]))\n\
             (select (?a :account/then {{:html ?row}}))"
        );
        let mut watched = watched(&notebook, &text)?;
        let mut receiver = Receiver::new(&watched)?;
        let shown = receiver.step(&mut watched, &notebook).await?;
        assert_eq!(shown.lines().count(), lines, "{year}: {shown}");
        assert!(!shown.contains("bob"), "{year}: {shown}");
    }
    Ok(())
}

/// A notebook's blocks, each with a required label and an optional tag:
/// an optional field of an entity a many-valued read reaches.
const BLOCKS: &str = r#"
    (concept :nb/name :the xyz.nb/name :as text)
    (concept :nb/block :the xyz.nb/block :as entity)
    (concept :blk/label :the xyz.blk/label :as text)
    (concept :blk/tag :the xyz.blk/tag :as text)
    (concept :nb/item :the xyz.nb/item :as {:html any})
    (view/html (?n :nb/item ?item)
      (?n :nb/name _)
      (?n :nb/block* ?b)
      (?b :blk/label ?l :blk/tag ?t)
      (?item = [:div ... (distinct [:span {:data-block ?b :title ?t} ?l])]))"#;

/// The blocks of a notebook, each with an optional tag, drawn by a `span`
/// that shows the tag itself: the block's own outermost element. The tag is
/// read without `option`, so a block without it has no row. Watched while a
/// label and a tag change in one write and a tag is retracted, then a
/// block is added and the tag put back: each block's label and tag stay
/// together, the block whose tag is retracted goes and comes back, and
/// every frame holds what a view watched afresh holds.
#[dialog_common::test]
async fn it_draws_a_row_only_while_the_field_its_outermost_element_shows_has_a_value() -> Result<()>
{
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, BLOCKS).await?;
    write(
        &mut notebook,
        r#"(assert (nb:1 :nb/name "Notes"))
           (assert (nb:1 :nb/block* blk:0))
           (assert (nb:1 :nb/block* blk:1))
           (assert (nb:1 :nb/block* blk:2))
           (assert (blk:0 :blk/label "L0"))
           (assert (blk:1 :blk/label "L1" :blk/tag "x"))
           (assert (blk:2 :blk/label "L2" :blk/tag "y"))"#,
    )
    .await?;
    let select = format!("{BLOCKS}\n(select (?n :nb/item {{:html ?item}}))");
    let mut watched = watched(&notebook, &select)?;
    let mut receiver = Receiver::new(&watched)?;
    let check = async |watched: &mut Leveled,
                       receiver: &mut Receiver,
                       notebook: &Notebook|
           -> Result<String> {
        let shown = receiver.step(watched, notebook).await?;
        let mut afresh = self::watched(notebook, &select)?;
        let mut other = Receiver::new(&afresh)?;
        assert_eq!(other.step(&mut afresh, notebook).await?, shown);
        Ok(shown)
    };
    assert_eq!(
        check(&mut watched, &mut receiver, &notebook).await?,
        "nb:1 {}\n  blk:1 {b: blk:1, l: L1, t: x}\n  blk:2 {b: blk:2, l: L2, t: y}\n"
    );
    // The view drawn once, every chain read whole, draws the same.
    assert_eq!(
        drawn_once(&notebook, &select).await?,
        r#"<div><span data-block="blk:1" title="x">L1</span><span data-block="blk:2" title="y">L2</span></div>"#
    );
    write(
        &mut notebook,
        r#"(assert (blk:1 :blk/label "M1"))
           (assert (blk:2 :blk/tag "z"))
           (retract (blk:1 :blk/tag "x"))"#,
    )
    .await?;
    assert_eq!(
        check(&mut watched, &mut receiver, &notebook).await?,
        "nb:1 {}\n  blk:2 {b: blk:2, l: L2, t: z}\n"
    );
    write(
        &mut notebook,
        r#"(assert (nb:1 :nb/block* blk:3))
           (assert (blk:3 :blk/label "L3" :blk/tag "w"))
           (assert (blk:1 :blk/tag "x"))"#,
    )
    .await?;
    assert_eq!(
        check(&mut watched, &mut receiver, &notebook).await?,
        "nb:1 {}\n  blk:1 {b: blk:1, l: M1, t: x}\n  blk:2 {b: blk:2, l: L2, t: z}\n  blk:3 {b: blk:3, l: L3, t: w}\n"
    );
    Ok(())
}

/// A view of `BLOCKS` whose block is a `li` holding its label and the
/// element `tagged` that mentions the tag.
fn tagged(element: &str) -> String {
    format!(
        "{BLOCKS}\n\
         (concept :nb/tagged :the xyz.nb/tagged :as {{:html any}})\n\
         (view/html (?n :nb/tagged ?item)\n  \
           (?n :nb/name _)
      (?n :nb/block* ?b)\n  \
           (?b :blk/label ?l :blk/tag (option ?t))\n  \
           (?item = [:ul ... (distinct [:li {{:data-block ?b}} ?l {element}])]))\n\
         (select (?n :nb/tagged {{:html ?item}}))"
    )
}

/// Watches the view `text` of `BLOCKS` over two blocks, `blk:1` tagged
/// `x` and `blk:0` with no tag, while `blk:0` is tagged `y` and the tag
/// retracted again: the frames, each checked against a view watched
/// afresh, and the mount's log.
async fn watched_tags(text: &str) -> Result<(Vec<String>, Vec<String>, Vec<String>)> {
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, BLOCKS).await?;
    write(
        &mut notebook,
        r#"(assert (nb:1 :nb/name "Notes"))
           (assert (nb:1 :nb/block* blk:0))
           (assert (nb:1 :nb/block* blk:1))
           (assert (blk:0 :blk/label "L0"))
           (assert (blk:1 :blk/label "L1" :blk/tag "x"))"#,
    )
    .await?;
    let mut watched = watched(&notebook, text)?;
    let mut receiver = Receiver::new(&watched)?;
    let tag = r#"(blk:0 :blk/tag "y")"#;
    let mut frames = Vec::new();
    let mut drawn = Vec::new();
    for write_next in [None, Some("assert"), Some("retract")] {
        if let Some(how) = write_next {
            write(&mut notebook, &format!("({how} {tag})")).await?;
        }
        let shown = receiver.step(&mut watched, &notebook).await?;
        let mut afresh = self::watched(&notebook, text)?;
        let mut other = Receiver::new(&afresh)?;
        assert_eq!(other.step(&mut afresh, &notebook).await?, shown);
        frames.push(shown);
        drawn.push(drawn_once(&notebook, text).await?);
    }
    Ok((frames, drawn, receiver.log.lines().to_vec()))
}

/// A single-valued optional field shown as the text of an element nested
/// in the block's: the block's row stays where the tag is absent, and the
/// nested element is drawn once with the tag and not at all without it.
/// Tagging the block and taking the tag away adds and removes that
/// element alone.
#[dialog_common::test]
async fn it_draws_an_element_whose_text_is_an_optional_field_once_or_not_at_all() -> Result<()> {
    let (frames, drawn, log) = watched_tags(&tagged("(option [:i ?t])")).await?;
    assert_eq!(
        frames,
        [
            "nb:1 {}\n  blk:0 {b: blk:0, l: L0}\n  blk:1 {b: blk:1, l: L1}\n     {t: x}\n",
            "nb:1 {}\n  blk:0 {b: blk:0, l: L0}\n     {t: y}\n  blk:1 {b: blk:1, l: L1}\n     {t: x}\n",
            "nb:1 {}\n  blk:0 {b: blk:0, l: L0}\n  blk:1 {b: blk:1, l: L1}\n     {t: x}\n",
        ]
    );
    assert_eq!(
        log,
        [
            "insert nb:1",
            "insert nb:1/blk:0",
            "insert nb:1/blk:1",
            "insert nb:1/blk:1/",
            "insert nb:1/blk:0/",
            "remove nb:1/blk:0/",
        ]
    );
    assert_eq!(
        drawn,
        [
            r#"<ul><li data-block="blk:0">L0</li><li data-block="blk:1">L1<i>x</i></li></ul>"#,
            r#"<ul><li data-block="blk:0">L0<i>y</i></li><li data-block="blk:1">L1<i>x</i></li></ul>"#,
            r#"<ul><li data-block="blk:0">L0</li><li data-block="blk:1">L1<i>x</i></li></ul>"#,
        ]
    );
    Ok(())
}

/// A single-valued optional field written in an attribute of an element
/// nested in the block's: marked, where the tag is absent the whole element is
/// left out, not the attribute alone, and the block's row stays.
#[dialog_common::test]
async fn it_leaves_out_the_element_an_absent_optional_field_is_an_attribute_of() -> Result<()> {
    let (frames, drawn, _) = watched_tags(&tagged("(option [:i {:title ?t}])")).await?;
    assert_eq!(
        frames,
        [
            "nb:1 {}\n  blk:0 {b: blk:0, l: L0}\n  blk:1 {b: blk:1, l: L1}\n     {t: x}\n",
            "nb:1 {}\n  blk:0 {b: blk:0, l: L0}\n     {t: y}\n  blk:1 {b: blk:1, l: L1}\n     {t: x}\n",
            "nb:1 {}\n  blk:0 {b: blk:0, l: L0}\n  blk:1 {b: blk:1, l: L1}\n     {t: x}\n",
        ]
    );
    assert_eq!(
        drawn,
        [
            r#"<ul><li data-block="blk:0">L0</li><li data-block="blk:1">L1<i title="x"></i></li></ul>"#,
            r#"<ul><li data-block="blk:0">L0<i title="y"></i></li><li data-block="blk:1">L1<i title="x"></i></li></ul>"#,
            r#"<ul><li data-block="blk:0">L0</li><li data-block="blk:1">L1<i title="x"></i></li></ul>"#,
        ]
    );
    Ok(())
}

/// A notebook's blocks, each with notes, a many-valued field that may be
/// empty, shown in a repeat inside the block's element.
const NOTED: &str = r#"
    (concept :nb/name :the xyz.nb/name :as text)
    (concept :nb/block :the xyz.nb/block :as entity)
    (concept :blk/label :the xyz.blk/label :as text)
    (concept :blk/note :the xyz.blk/note :as text)
    (concept :nb/noted :the xyz.nb/noted :as {:html any})
    (view/html (?n :nb/noted ?item)
      (?n :nb/name _)
      (?n :nb/block* ?b)
      (?b :blk/label ?l)
      (?b :blk/note* ?x)
      (?item = [:div ... (distinct [:span {:data-block ?b} ?l ... (distinct [:i ?x])])]))"#;

/// A block with no notes keeps its row beside a block that has two, and
/// draws no element that mentions a note: an element that mentions a
/// many-valued field is drawn once per value, and an empty field has
/// none. Notes asserted are drawn one per note, and a block whose notes
/// are all retracted keeps its row and draws none again.
#[dialog_common::test]
async fn it_keeps_the_row_of_each_entity_a_many_read_reaches_with_an_empty_many_field() -> Result<()>
{
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, NOTED).await?;
    write(
        &mut notebook,
        r#"(assert (nb:1 :nb/name "Notes"))
           (assert (nb:1 :nb/block* blk:0))
           (assert (nb:1 :nb/block* blk:1))
           (assert (blk:0 :blk/label "L0"))
           (assert (blk:1 :blk/label "L1" :blk/note* "a"))
           (assert (blk:1 :blk/note* "b"))"#,
    )
    .await?;
    let select = format!("{NOTED}\n(select (?n :nb/noted {{:html ?item}}))");
    let mut watched = watched(&notebook, &select)?;
    let mut receiver = Receiver::new(&watched)?;
    assert_eq!(
        receiver.step(&mut watched, &notebook).await?,
        "nb:1 {}\n  blk:0 {b: blk:0, l: L0}\n  blk:1 {b: blk:1, l: L1}\n    a {x: a}\n    b {x: b}\n"
    );
    // The view drawn once, every chain read whole, draws the same.
    assert_eq!(
        drawn_once(&notebook, &select).await?,
        r#"<div><span data-block="blk:0">L0</span><span data-block="blk:1">L1<i>a</i><i>b</i></span></div>"#
    );
    write(
        &mut notebook,
        r#"(assert (blk:0 :blk/note* "c"))
           (assert (blk:0 :blk/note* "d"))"#,
    )
    .await?;
    assert_eq!(
        receiver.step(&mut watched, &notebook).await?,
        "nb:1 {}\n  blk:0 {b: blk:0, l: L0}\n    c {x: c}\n    d {x: d}\n  blk:1 {b: blk:1, l: L1}\n    a {x: a}\n    b {x: b}\n"
    );
    write(
        &mut notebook,
        r#"(retract (blk:1 :blk/note* "a"))
           (retract (blk:1 :blk/note* "b"))"#,
    )
    .await?;
    assert_eq!(
        receiver.step(&mut watched, &notebook).await?,
        "nb:1 {}\n  blk:0 {b: blk:0, l: L0}\n    c {x: c}\n    d {x: d}\n  blk:1 {b: blk:1, l: L1}\n"
    );
    Ok(())
}

/// An optional field that comes, goes and comes back between frames:
/// the row stays, and the element that mentions the field is drawn,
/// taken away and drawn again, and a receiver given each frame holds
/// what one given the snapshot holds.
#[dialog_common::test]
async fn it_carries_an_optional_field_absent_and_back_between_frames() -> Result<()> {
    let mut notebook = accounts().await?;
    let mut watched = watched(
        &notebook,
        &format!("{ACCOUNTS}\n(select (?a :account/row {{:html ?row}}))"),
    )?;
    let mut receiver = Receiver::new(&watched)?;
    let without = "account:ann {n: ann}\n   {r: 2026}\naccount:bob {n: bob}\n";
    let with = "account:ann {n: ann}\n   {r: 2026}\naccount:bob {n: bob}\n   {r: 2030}\n";
    assert_eq!(receiver.step(&mut watched, &notebook).await?, without);
    let retired = r#"(account:bob :account/retired-at "2030")"#;
    write(&mut notebook, &format!("(assert {retired})")).await?;
    assert_eq!(receiver.step(&mut watched, &notebook).await?, with);
    write(&mut notebook, &format!("(retract {retired})")).await?;
    assert_eq!(receiver.step(&mut watched, &notebook).await?, without);
    write(&mut notebook, &format!("(assert {retired})")).await?;
    assert_eq!(receiver.step(&mut watched, &notebook).await?, with);
    Ok(())
}
