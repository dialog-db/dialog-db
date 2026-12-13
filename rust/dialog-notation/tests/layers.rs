//! `in:` on a line names any layer a stack declares, or a variable: a
//! write lands in the layer it names, and a read with a variable binds
//! the layer each row is in. A write's layer variable must be bound by
//! what the write reads, and one nothing binds is refused when the
//! document is checked.

#![allow(deprecated)]

use anyhow::Result;
use dialog_notation::apply::Writer;
use dialog_notation::{Analyzer, Error, apply, check, stage};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_repository::{Branch, Stack};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const CONCEPTS: &str = r#"
    (concept (note ?t text: ?x)
      (xyz.note/text of: ?t is: ?x as: :text cardinality: :one))
    (concept (draft ?t text: ?x)
      (xyz.draft/text of: ?t is: ?x as: :text cardinality: :one in: :session))"#;

/// Every row the selects of `text` answer on `branch`, as text, sorted.
async fn answers<E: Writer>(
    analyzer: &mut Analyzer,
    branch: &Branch,
    operator: &E,
    text: &str,
) -> Result<Vec<String>> {
    let checked = check(analyzer, text);
    let applied = apply(branch, &checked, operator).await?;
    let mut rows = Vec::new();
    for form in applied.answers.forms {
        let answered = form.answered?;
        rows.extend(answered.iter().map(ToString::to_string));
    }
    rows.sort();
    Ok(rows)
}

/// `text` staged into a transaction of `stack` and committed.
async fn staged<E: Writer>(
    analyzer: &mut Analyzer,
    branch: &Branch,
    stack: &Stack,
    operator: &E,
    text: &str,
) -> Result<()> {
    let checked = check(analyzer, text);
    if let Some(refused) = checked.refusals().next() {
        anyhow::bail!("{text} was refused: {refused:?}");
    }
    let (transaction, _) = stage(stack.transaction(), &checked, operator).await?;
    transaction.commit().publish().perform(operator).await?;
    branch.refresh(operator).await?;
    Ok(())
}

/// A write `in: :session`, a line's and a concept line's, lands in the
/// stack's session layer and not in the primary: the primary's read
/// finds neither, and a read binding `in: ?layer` over the stack finds
/// each in `session:`, beside the note written with no layer, in the
/// primary, `memory:`.
async fn writes_into_a_named_layer_and_reads_the_layer_back<E: Writer>(
    branch: &Branch,
    operator: &E,
) -> Result<()> {
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    answers(&mut analyzer, branch, operator, CONCEPTS).await?;
    // One stack: the session layer is the stack's own, minted when it
    // opens and gone with it.
    let stack = branch.stack().perform(operator).await?;

    staged(
        &mut analyzer,
        branch,
        &stack,
        operator,
        r#"(assert (note x:1 text: "kept"))
           (assert (xyz.note/text of: x:2 is: "for now" in: :session))
           (assert (draft x:3 text: "a draft"))"#,
    )
    .await?;

    assert_eq!(
        answers(
            &mut analyzer,
            branch,
            operator,
            "(select (xyz.note/text of: ?t is: ?x))"
        )
        .await?,
        vec![r#"(xyz.note x:1 text: "kept")"#],
        "the primary holds the note written with no layer, and not the session's"
    );
    assert_eq!(
        answers(
            &mut analyzer,
            branch,
            operator,
            "(select (xyz.draft/text of: ?t is: ?x))"
        )
        .await?,
        Vec::<String>::new(),
        "a concept line in: :session writes nothing into the primary"
    );

    // What each row was read from, recorded in the primary, where the
    // branch's select can answer it.
    staged(
        &mut analyzer,
        branch,
        &stack,
        operator,
        "(assert (xyz.seen/in of: ?t is: ?l) (xyz.note/text of: ?t is: ?x in: ?l))
         (assert (xyz.seen/in of: ?t is: ?l) (xyz.draft/text of: ?t is: ?x in: ?l))",
    )
    .await?;
    assert_eq!(
        answers(
            &mut analyzer,
            branch,
            operator,
            "(select (xyz.seen/in of: ?t is: ?l))"
        )
        .await?,
        vec![
            "(xyz.seen x:1 in: :memory)".to_string(),
            "(xyz.seen x:2 in: :session)".to_string(),
            "(xyz.seen x:3 in: :session)".to_string(),
        ],
        "each row's layer, bound by in: ?l"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_writes_into_a_named_layer_and_reads_the_layer_back_on_a_volatile_stack() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    writes_into_a_named_layer_and_reads_the_layer_back(&branch, &operator).await
}

/// On the filesystem provider.
///
/// Native only: the filesystem provider is the native one. In the
/// browser a peer is kept in IndexedDB and OPFS, and the web run of
/// `it_writes_into_a_named_layer_and_reads_the_layer_back_on_a_volatile_stack`
/// pins the same layers there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_writes_into_a_named_layer_and_reads_the_layer_back_on_a_filesystem_stack() -> Result<()>
{
    let root = tempfile::tempdir()?;
    let (operator, branch) = filesystem::branch(root.path()).await?;
    writes_into_a_named_layer_and_reads_the_layer_back(&branch, &operator).await
}

/// A view of a draft, for what the live driver shows of one.
///
/// A view reads the agreed spelling, so the draft's text is claimed
/// there too, of the same attribute, in the same layer.
const DRAFT_VIEW: &str = r#"
    (claim (:draft/text text :in :session) :xyz.draft/text)
    (claim (:draft/line {:html any}) :xyz.draft/line)
    (view (?d :draft/line {:html ?line})
      (?d :draft/text ?x)
      (?line = [:p ?x]))"#;

/// A write `in: :session` through a bare branch, with no stack, lands in
/// the branch's own overlay. The maintainer decided on 2026-12-01 that
/// this is intended, and not refused. The overlay's sequence moves and
/// the branch's revision does not. A read of the primary, `in: :memory`,
/// finds nothing. The live driver, which subscribes through the branch,
/// shows the draft.
async fn writes_into_session_through_a_bare_branch<E>(branch: &Branch, operator: &E) -> Result<()>
where
    E: Writer + dialog_notation::live::Reader,
{
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    answers(&mut analyzer, branch, operator, CONCEPTS).await?;
    let revision = branch.revision();
    let sequence = branch.overlay().revision().sequence;
    answers(
        &mut analyzer,
        branch,
        operator,
        r#"(assert (draft draft:1 text: "hi"))"#,
    )
    .await?;
    assert!(
        branch.overlay().revision().sequence > sequence,
        "the write is an instant of the branch's overlay"
    );
    assert_eq!(branch.revision(), revision, "nothing is committed");
    assert_eq!(
        answers(
            &mut analyzer,
            branch,
            operator,
            "(select (xyz.draft/text of: ?d is: ?x cardinality: :one in: :memory))",
        )
        .await?,
        Vec::<String>::new(),
        "the primary holds no draft"
    );

    let text = format!("{CONCEPTS}{DRAFT_VIEW}\n(select (?d :draft/line {{:html ?line}}))");
    let checked = check(
        &mut Analyzer::new()?.with_policies(dialog_html::policies()),
        &text,
    );
    if let Some(refused) = checked.refusals().next() {
        anyhow::bail!("the draft's view is refused: {refused:?}");
    }
    let subscription = checked
        .steps()
        .iter()
        .find_map(|step| match step {
            dialog_notation::Step::Subscribed(subscription) => Some((**subscription).clone()),
            _ => None,
        })
        .ok_or_else(|| anyhow::anyhow!("the draft's view is subscribed"))?;
    let mut leveled = dialog_notation::live::Live::new(branch.clone()).watch(&subscription)?;
    let mut mount = dialog_notation::view::mount::Mount::new(leveled.chains().to_vec())?;
    let mut page = dialog_html::HtmlMount::new(
        dialog_html::StringHost::default(),
        dialog_notation::view::places::Places::shaped(
            &subscription.shaped,
            &dialog_html::policies(),
        )?,
    )?;
    page.apply(&mount.apply(leveled.poll(operator).await?)?)?;
    assert_eq!(page.host().html(), "<p>hi</p>", "the driver shows it");
    Ok(())
}

#[dialog_common::test]
async fn it_writes_into_session_through_a_bare_branch_on_a_volatile_branch() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    writes_into_session_through_a_bare_branch(&branch, &operator).await
}

/// On the filesystem provider.
///
/// Native only: the filesystem provider is the native one. In the
/// browser the web run of
/// `it_writes_into_session_through_a_bare_branch_on_a_volatile_branch`
/// pins the same overlay there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_writes_into_session_through_a_bare_branch_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, branch) = filesystem::branch(root.path()).await?;
    writes_into_session_through_a_bare_branch(&branch, &operator).await
}

/// The claims and the toggle of [`writes_back_into_the_layer_it_read`],
/// in the generic form: the command names the layer `?layer`, and the
/// toggle reads the item's state there and writes the flipped state into
/// that same layer. The command binds the layer: a single-valued read
/// whose layer only the head names is refused at check
/// (`Error::EveryLayer`), since it would read every layer's value.
const LAYERED_TOGGLE: &str = "
(claim (:grocery/done boolean) {:the :demo.grocery/done :cardinality :one})
(command (:grocery/toggle {:item entity :layer entity}) {:the :demo.grocery/toggle})
(induce {:when   #{(_ :grocery/toggle {:item ?item :layer ?layer})
                   (?layer claim/one {:the :demo.grocery/done :of ?item :is (boolean ?done)})
                   (?done boolean/not ?flipped)}
         :assert #{(?layer claim/one {:the :demo.grocery/done :of ?item :is ?flipped})}})";

/// A rule of the generic form whose write names the layer a premise
/// bound, `?layer`, writes into the layer the value was read from: an
/// item whose state is in the stack's session layer is flipped there,
/// and the primary holds no state of it, before or after.
async fn writes_back_into_the_layer_it_read<E: Writer>(
    branch: &Branch,
    operator: &E,
) -> Result<()> {
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    answers(&mut analyzer, branch, operator, LAYERED_TOGGLE).await?;
    let stack = branch.stack().perform(operator).await?;
    staged(
        &mut analyzer,
        branch,
        &stack,
        operator,
        "(induce {:assert #{(:session claim/one {:the :demo.grocery/done :of item:1 :is false})}})",
    )
    .await?;
    let held = |stack: &Stack| -> Result<Vec<String>> {
        let own = stack
            .layer(&dialog_repository::session_layer())
            .and_then(|layer| layer.ephemeral())
            .ok_or_else(|| anyhow::anyhow!("the stack's own layer"))?;
        let mut held: Vec<String> = own
            .scan(
                &dialog_corpus::Selector::new()
                    .the("demo.grocery/done".parse::<dialog_corpus::Relation>()?)
                    .of("item:1".parse()?),
            )
            .into_iter()
            .map(|fact| format!("{:?}", fact.is))
            .collect();
        held.sort();
        Ok(held)
    };
    assert_eq!(
        held(&stack)?,
        ["Boolean(false)"],
        "the state is in session:"
    );

    staged(
        &mut analyzer,
        branch,
        &stack,
        operator,
        "(:grocery/toggle {:item item:1 :layer session:})",
    )
    .await?;
    assert_eq!(
        held(&stack)?,
        ["Boolean(true)"],
        "the flipped state is written into the layer it was read from"
    );
    assert_eq!(
        answers(
            &mut analyzer,
            branch,
            operator,
            "(select (?i :grocery/done ?d))"
        )
        .await?,
        Vec::<String>::new(),
        "and the primary holds no state of the item"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_writes_back_into_the_layer_it_read_on_a_volatile_stack() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    writes_back_into_the_layer_it_read(&branch, &operator).await
}

/// On the filesystem provider.
///
/// Native only: the filesystem provider is the native one. In the
/// browser the web run of
/// `it_writes_back_into_the_layer_it_read_on_a_volatile_stack` pins the
/// same write there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_writes_back_into_the_layer_it_read_on_a_filesystem_stack() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, branch) = filesystem::branch(root.path()).await?;
    writes_back_into_the_layer_it_read(&branch, &operator).await
}

/// A session on a peer kept on the filesystem.
#[cfg(not(target_arch = "wasm32"))]
#[path = "support/filesystem.rs"]
mod filesystem;

/// Layers end to end: declared by a document, written and read by name,
/// read and written by rules, kept live and sent to from a view, all
/// through a stack.
#[path = "layers/end_to_end.rs"]
mod end_to_end;

/// Claims in short names, none naming a layer, and a short-form rule
/// whose head names none either and whose premise reads a title in any
/// layer: each title is echoed. A second rule, of the generic form,
/// pins its head to the primary, `:memory`.
const NOTES: &str = r#"
(claim (:note/draft text) {:the :xyz.note/draft :cardinality :one})
(claim (:note/title text) {:the :xyz.note/title :cardinality :one})
(claim (:note/echo text) {:the :xyz.note/echo :cardinality :one})
(claim (:note/kept text) {:the :xyz.note/kept :cardinality :one})
(assert (?n :note/echo ?t) (?n :note/title ?t))
(induce {:when   #{(_ claim/one {:the :xyz.note/title :of ?n :is (text ?t)})}
         :assert #{(:memory claim/one {:the :xyz.note/kept :of ?n :is ?t})}})"#;

/// A title of `of` written into the primary, durable, whatever is
/// selected.
fn title(of: &str, text: &str) -> String {
    format!(
        r#"(induce {{:assert #{{(:memory claim/one {{:the :xyz.note/title :of {of} :is "{text}"}})}}}})"#
    )
}

/// The layer a session layer of the stack is selected into: declared on
/// the branch, so the stack opened after builds it.
async fn declare_selectable<E: Writer>(
    branch: &Branch,
    operator: &E,
) -> Result<dialog_corpus::Entity> {
    let layer: dialog_corpus::Entity = "session:notes".parse()?;
    branch
        .transaction()
        .assert(dialog_repository::LayerDeclaration::new(
            layer.clone(),
            dialog_repository::LayerType::Session,
        ))
        .commit()
        .publish()
        .perform(operator)
        .await?;
    branch.refresh(operator).await?;
    Ok(layer)
}

/// The values of `the` on `of` the ephemeral layer `layer` of `stack`
/// holds, as text, sorted.
fn held_in(
    stack: &Stack,
    layer: &dialog_corpus::Entity,
    the: &str,
    of: &str,
) -> Result<Vec<String>> {
    let own = stack
        .layer(layer)
        .and_then(|layer| layer.ephemeral())
        .ok_or_else(|| anyhow::anyhow!("the layer {layer}"))?;
    let mut held: Vec<String> = own
        .scan(
            &dialog_corpus::Selector::new()
                .the(the.parse::<dialog_corpus::Relation>()?)
                .of(of.parse()?),
        )
        .into_iter()
        .map(|fact| format!("{:?}", fact.is))
        .collect();
    held.sort();
    Ok(held)
}

/// The values of `xyz.note/<name>` on `of` the primary holds, as rows.
async fn in_primary<E: Writer>(
    analyzer: &mut Analyzer,
    branch: &Branch,
    operator: &E,
    name: &str,
    of: &str,
) -> Result<Vec<String>> {
    answers(
        analyzer,
        branch,
        operator,
        &format!("(select (xyz.note/{name} of: {of} is: ?x cardinality: :one in: :memory))"),
    )
    .await
}

/// A short-form write names no layer, and lands in the layer the stack
/// has selected when its commit lands (`:active`): a plain asserted fact,
/// `(n:2 :note/draft "selected")`, and the head of a short-form rule each
/// land in the selected layer while one is selected, and in the primary
/// while none is. A write naming `:memory`, a fact's or a rule head's,
/// lands in the primary even while a layer is selected.
async fn lands_a_short_form_write_in_the_selected_layer<E: Writer>(
    branch: &Branch,
    operator: &E,
) -> Result<()> {
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    answers(&mut analyzer, branch, operator, NOTES).await?;
    let selectable = declare_selectable(branch, operator).await?;
    let stack = branch.stack().perform(operator).await?;

    // Nothing selected: the primary.
    staged(
        &mut analyzer,
        branch,
        &stack,
        operator,
        &format!(r#"(n:1 :note/draft "primary") {}"#, title("n:1", "one")),
    )
    .await?;
    for name in ["draft", "echo", "kept"] {
        assert_eq!(
            in_primary(&mut analyzer, branch, operator, name, "n:1")
                .await?
                .len(),
            1,
            "with nothing selected, {name} lands in the primary"
        );
        assert!(held_in(&stack, &selectable, &format!("xyz.note/{name}"), "n:1")?.is_empty());
    }

    // A layer selected: the selected layer.
    stack
        .select(Some(selectable.clone()))
        .perform(operator)
        .await?;
    staged(
        &mut analyzer,
        branch,
        &stack,
        operator,
        &format!(
            r#"(n:2 :note/draft "selected") {}
               (induce {{:assert #{{(:memory claim/one {{:the :xyz.note/draft :of n:3 :is "pinned"}})}}}})"#,
            title("n:2", "two")
        ),
    )
    .await?;
    assert_eq!(
        held_in(&stack, &selectable, "xyz.note/draft", "n:2")?,
        [r#"String("selected")"#],
        "a plain asserted fact lands in the selected layer"
    );
    assert_eq!(
        held_in(&stack, &selectable, "xyz.note/echo", "n:2")?,
        [r#"String("two")"#],
        "a short-form rule's head lands in the selected layer"
    );
    for name in ["draft", "echo"] {
        assert!(
            in_primary(&mut analyzer, branch, operator, name, "n:2")
                .await?
                .is_empty(),
            "and {name} not in the primary"
        );
    }
    assert_eq!(
        in_primary(&mut analyzer, branch, operator, "draft", "n:3").await?,
        [r#"(xyz.note n:3 draft: "pinned")"#],
        "a fact naming :memory lands in the primary while a layer is selected"
    );
    assert!(held_in(&stack, &selectable, "xyz.note/draft", "n:3")?.is_empty());
    assert_eq!(
        in_primary(&mut analyzer, branch, operator, "kept", "n:2").await?,
        [r#"(xyz.note n:2 kept: "two")"#],
        "a rule head naming :memory lands in the primary while a layer is selected"
    );
    assert!(held_in(&stack, &selectable, "xyz.note/kept", "n:2")?.is_empty());
    Ok(())
}

#[dialog_common::test]
async fn it_lands_a_short_form_write_in_the_selected_layer_on_a_volatile_stack() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    lands_a_short_form_write_in_the_selected_layer(&branch, &operator).await
}

/// On the filesystem provider.
///
/// Native only: the filesystem provider is the native one. In the
/// browser the web run of
/// `it_lands_a_short_form_write_in_the_selected_layer_on_a_volatile_stack`
/// pins the same placement there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_lands_a_short_form_write_in_the_selected_layer_on_a_filesystem_stack() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, branch) = filesystem::branch(root.path()).await?;
    lands_a_short_form_write_in_the_selected_layer(&branch, &operator).await
}

/// The hazard a premise on the selection would carry, in the notation:
/// a plain asserted fact, an `induce` with no premise, and a short-form
/// rule whose premises read durable facts alone are each written once;
/// selecting a layer and dispatching, then selecting back and
/// dispatching, writes nothing new anywhere, neither into the primary
/// nor into the selected layer. Where a write lands is bound as its
/// commit lands, and is no premise.
async fn writes_nothing_again_when_only_the_selection_moves<E: Writer>(
    branch: &Branch,
    operator: &E,
) -> Result<()> {
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    answers(&mut analyzer, branch, operator, NOTES).await?;
    let selectable = declare_selectable(branch, operator).await?;
    let stack = branch.stack().perform(operator).await?;
    staged(
        &mut analyzer,
        branch,
        &stack,
        operator,
        &format!(r#"(d:1 :note/draft "hi") {}"#, title("d:1", "one")),
    )
    .await?;
    assert_eq!(
        in_primary(&mut analyzer, branch, operator, "draft", "d:1").await?,
        [r#"(xyz.note d:1 draft: "hi")"#],
        "the fact was written once, into the primary"
    );
    assert_eq!(
        in_primary(&mut analyzer, branch, operator, "echo", "d:1").await?,
        [r#"(xyz.note d:1 echo: "one")"#],
        "the rule fired once, into the primary"
    );
    let layer = stack
        .layer(&selectable)
        .and_then(|layer| layer.ephemeral())
        .ok_or_else(|| anyhow::anyhow!("the selectable layer"))?
        .clone();
    let (head, sequence) = (branch.revision(), layer.revision().sequence);

    for selection in [Some(selectable.clone()), None] {
        stack.select(selection.clone()).perform(operator).await?;
        stack
            .assert(dialog_corpus::Changes::new())
            .perform(operator)
            .await?;
        branch.refresh(operator).await?;
        assert_eq!(
            branch.revision(),
            head,
            "selecting {selection:?} and dispatching wrote nothing into the primary"
        );
        assert_eq!(
            layer.revision().sequence,
            sequence,
            "selecting {selection:?} and dispatching wrote nothing into the selectable layer"
        );
        for name in ["draft", "echo"] {
            assert!(held_in(&stack, &selectable, &format!("xyz.note/{name}"), "d:1")?.is_empty());
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_writes_nothing_again_when_only_the_selection_moves_on_a_volatile_stack() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    writes_nothing_again_when_only_the_selection_moves(&branch, &operator).await
}

/// On the filesystem provider.
///
/// Native only: the filesystem provider is the native one. In the
/// browser the web run of
/// `it_writes_nothing_again_when_only_the_selection_moves_on_a_volatile_stack`
/// pins the same there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_writes_nothing_again_when_only_the_selection_moves_on_a_filesystem_stack() -> Result<()>
{
    let root = tempfile::tempdir()?;
    let (operator, branch) = filesystem::branch(root.path()).await?;
    writes_nothing_again_when_only_the_selection_moves(&branch, &operator).await
}

/// `text` is refused when it is checked, with one refusal `refused`
/// takes, and staging it stages nothing: the primary holds no draft of
/// `d:1` after.
async fn refuses_and_writes_nothing(
    analyzer: &mut Analyzer,
    branch: &Branch,
    operator: &impl Writer,
    text: &str,
    refused: impl Fn(&Error) -> bool,
) -> Result<()> {
    let checked = check(analyzer, text);
    let refusals: Vec<_> = checked.refusals().collect();
    assert!(
        matches!(refusals.as_slice(), [refusal] if refusal.refusal.as_ref().is_some_and(&refused)),
        "{text}: {refusals:?}"
    );
    let stack = branch.stack().perform(operator).await?;
    let (transaction, report) = stage(stack.transaction(), &checked, operator).await?;
    assert!(
        report.forms.iter().all(|form| form.did.is_empty())
            && report.forms.iter().any(|form| form.refused.is_some()),
        "{text}: {report:?}"
    );
    transaction.commit().publish().perform(operator).await?;
    branch.refresh(operator).await?;
    assert!(
        in_primary(analyzer, branch, operator, "draft", "d:1")
            .await?
            .is_empty(),
        "{text} wrote nothing"
    );
    Ok(())
}

/// A fact an `induce` asserts or retracts in the layer `_`, any layer,
/// is refused as [`Error::Unplaced`], naming `:active`, a layer and a
/// bound variable; a read keeps `_`.
#[dialog_common::test]
async fn it_refuses_a_write_into_any_layer() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    answers(&mut analyzer, &branch, &operator, NOTES).await?;
    for text in [
        r#"(induce {:assert #{(_ claim/one {:the :xyz.note/draft :of d:1 :is "hi"})}})"#,
        r#"(induce {:retract #{(_ claim/one {:the :xyz.note/draft :of d:1 :is "hi"})}})"#,
        r#"(induce {:when   #{(_ claim/one {:the :xyz.note/title :of ?n :is (text ?t)})}
                    :assert #{(_ claim/one {:the :xyz.note/draft :of ?n :is ?t})}})"#,
    ] {
        refuses_and_writes_nothing(&mut analyzer, &branch, &operator, text, |error| {
            matches!(error, Error::Unplaced(_))
                && [":active", ":memory", "?layer"]
                    .iter()
                    .all(|named| error.to_string().contains(named))
        })
        .await?;
    }
    Ok(())
}

/// A read of the layer `:active`, which names where a write lands and
/// holds no facts, is refused as [`Error::AliasRead`] when the document
/// is checked, in a rule's `:when` and `:unless` alike, rather than when
/// the rule runs.
#[dialog_common::test]
async fn it_refuses_a_read_of_active() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    answers(&mut analyzer, &branch, &operator, NOTES).await?;
    for text in [
        r#"(induce {:when   #{(:active claim/one {:the :xyz.note/title :of ?n :is (text ?t)})}
                    :assert #{(?n :note/draft ?t)}})"#,
        r#"(induce {:when   #{(_ claim/one {:the :xyz.note/title :of ?n :is (text ?t)})}
                    :unless #{(:active claim/one {:the :xyz.note/echo :of ?n :is (text _)})}
                    :assert #{(?n :note/draft ?t)}})"#,
    ] {
        refuses_and_writes_nothing(&mut analyzer, &branch, &operator, text, |error| {
            matches!(error, Error::AliasRead(_)) && error.to_string().contains(":active")
        })
        .await?;
    }
    Ok(())
}

/// A retraction of whatever a cell holds, `_`, in `:active`, what a
/// short form writes into, is refused as [`Error::Unsupported`]: it reads
/// the cell in the layer it retracts from, and the engine reads no
/// `:active`. Naming the layer, `:memory`, retracts it
/// (`tests/engine_rules.rs`, `it_retracts_whatever_a_cell_holds`).
#[dialog_common::test]
async fn it_refuses_a_retraction_of_a_whole_cell_in_active() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    answers(&mut analyzer, &branch, &operator, NOTES).await?;
    for text in [
        "(induce {:when    #{(?n :note/title ?t)}
                  :retract #{(?n :note/draft _)}})",
        "(induce {:when    #{(?n :note/title ?t)}
                  :retract #{(:active claim/one {:the :xyz.note/draft :of ?n :is _})}})",
    ] {
        refuses_and_writes_nothing(
            &mut analyzer,
            &branch,
            &operator,
            text,
            |error| matches!(error, Error::Unsupported(message) if message.contains("`:active`")),
        )
        .await?;
    }
    Ok(())
}

/// A write whose layer is a variable nothing binds is refused when the
/// document is checked, naming the variable, for a write with no
/// premise and for one whose premises bind other variables; staging it
/// stages nothing.
#[dialog_common::test]
async fn it_refuses_a_write_into_a_layer_nothing_binds() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    answers(&mut analyzer, &branch, &operator, CONCEPTS).await?;
    for text in [
        r#"(assert (xyz.note/text of: x:1 is: "x" in: ?l))"#,
        r#"(assert (xyz.note/text of: ?t is: ?x in: ?l) (note ?t text: ?x))"#,
        r#"(rule (assert (xyz.note/text of: ?t is: ?x in: ?l)) (note ?t text: ?x))"#,
    ] {
        let checked = check(&mut analyzer, text);
        let refused: Vec<_> = checked.refusals().collect();
        assert!(
            matches!(
                refused.as_slice(),
                [refusal] if matches!(refusal.refusal, Some(Error::Refused(_)))
                    && refusal.message.contains("?l")
            ),
            "{text}: {refused:?}"
        );
        let stack = branch.stack().perform(&operator).await?;
        let (_, report) = stage(stack.transaction(), &checked, &operator).await?;
        assert!(
            report.forms[0].refused.is_some() && report.forms[0].did.is_empty(),
            "{text}: {report:?}"
        );
    }
    Ok(())
}
