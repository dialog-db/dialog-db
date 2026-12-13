path = "rust/dialog-notation/tests/levels.rs"
with open(path) as f:
    text = f.read()

def swap(old, new):
    global text
    assert old in text, old[:80]
    text = text.replace(old, new)

swap('''        (query (todo/crossed ?t is: ?line)
          (todo ?t title: ?title)
          (list ?l name: ?name)
          (view ?line [:li {:title ?title} ?name]))"#;''', '''        (claim (:todo/crossed {:html any}) :xyz.todo/crossed)
        (view (?t :todo/crossed {:html ?line})
          (todo ?t title: ?title)
          (list ?l name: ?name)
          (?line = [:li {:title ?title} ?name]))"#;''')
swap('''    let mut watched = live.watch_plan(
        plan_of(&format!("{CROSSED}\\n(select (todo/crossed ?t is: ?line))"))?,
        None,
    )?;''', '''    let mut watched = live.watch(&shaped(&format!(
        "{CROSSED}\\n(select (?t :todo/crossed {{:html ?line}}))"
    ))?)?;''')

swap('''/// A view watched through frames alone, never polled for patches: the
/// first frame is every chain's snapshot, a commit after it is a batch,
/// and a receiver given only the snapshot holds the same rows.
#[dialog_common::test]
async fn it_frames_a_view_never_polled_for_patches() -> Result<()> {''', '''/// A view watched through frames: the first frame is every chain's
/// snapshot, a commit after it is a batch, and a receiver given only the
/// snapshot holds the same rows.
#[dialog_common::test]
async fn it_frames_a_view_as_snapshot_then_batches() -> Result<()> {''')

swap('''/// A view drawn from frames alone opens nothing of the patch path: no
/// rule is laid on the overlay for its layers and no layer is subscribed,
/// until a poll asks for patches; then each layer is.
#[dialog_common::test]
async fn it_opens_the_patch_path_only_when_patches_are_asked_for() -> Result<()> {''', '''/// A view kept by its frames lays no rule on the overlay: its levels are
/// the engine's subscriptions of its chains, and nothing else.
#[dialog_common::test]
async fn it_lays_no_rule_on_the_overlay_to_keep_a_view() -> Result<()> {''')
swap('''    assert!(watched.recomputes().is_empty(), "no layer is subscribed");
    assert_eq!(
        notebook.branch.overlay().revision().sequence,
        overlay,
        "no rule is laid for the layers"
    );
    watched.poll(&notebook.operator).await?;
    assert_eq!(watched.recomputes().len(), watched.plan().layers.len());
    Ok(())''', '''    assert_eq!(
        notebook.branch.overlay().revision().sequence,
        overlay,
        "no rule is laid for the view"
    );
    Ok(())''')

swap('''/// A caller that only ever asks for frames sees a fact written to the
/// branch's overlay, as it sees a commit, and the patch path stays
/// closed throughout: no layer is subscribed, so the patch maintainer,
/// which only a poll feeds, is given nothing.''', '''/// A fact written to the branch's overlay is seen in the next frame, as
/// a commit is.''')
swap('''    assert!(watched.recomputes().is_empty(), "no layer is subscribed");
    assert!(
        watched.tree().roots.is_empty(),
        "the maintainer holds nothing"
    );
    Ok(())''', '''    Ok(())''')
with open(path, "w") as f:
    f.write(text)
print("ok")
