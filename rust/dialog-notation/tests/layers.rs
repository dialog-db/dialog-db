//! `:in` on a fact or a claim names a layer by its name (`:memory`,
//! `:session`, `:channel`, or a name under one), or a variable: a write
//! lands in the layer it names, one naming none in the primary, and a
//! read with a variable binds the layer each row is in. A write's layer variable must be bound by
//! what the write reads, and one nothing binds is refused when the
//! document is checked.

#![allow(deprecated)]

use anyhow::Result;
use dialog_notation::apply::Writer;
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Error, apply, stage};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_repository::{Branch, Stack};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// Notes, in the layer a write names, drafts, and the layer a row was
/// seen in, of the layers `:seen/layer*` lists. A draft is kept in the
/// session: each fact of one says `:in :session`, as a claim says no
/// layer (decision A', 2026-12-20; the claim said `:in :session`, and a
/// second claim of the attribute, `:draft/any`, read it in other layers).
const CONCEPTS: &str = r#"
    (concept :note/text :the xyz.note/text :as text)
    (concept :draft/text :the xyz.draft/text :as text)
    (concept :seen/layer :the xyz.seen/layer :as entity)
    (concept :seen/in :the xyz.seen/in :as entity)"#;

/// Every row the selects of `text` answer on `branch`, as text, sorted.
async fn answers<E: Writer>(
    analyzer: &mut Analyzer,
    branch: &Branch,
    operator: &E,
    text: &str,
) -> Result<Vec<String>> {
    let checked = check(analyzer, text);
    let applied = apply(analyzer, branch, &checked, operator).await?;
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
    let (transaction, _) = stage(stack.transaction(), analyzer, &checked, operator).await?;
    analyzer.applied(&checked);
    transaction.commit().publish().perform(operator).await?;
    branch.refresh(operator).await?;
    Ok(())
}

/// A write into the session, a fact's `:in :session` and a write of a
/// claim kept there, lands in the stack's session layer and not in the
/// primary: the primary's read finds neither, and a read binding
/// `:in ?layer` over the stack finds each in `session:`, beside the note
/// written with no layer, in the primary, `memory:`.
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
        r#"(assert (x:1 :note/text "kept"))
           (assert (x:2 :note/text "for now" :in :session))
           (assert (x:3 :draft/text "a draft" :in :session))"#,
    )
    .await?;

    assert_eq!(
        answers(
            &mut analyzer,
            branch,
            operator,
            "(select (?t :note/text ?x))"
        )
        .await?,
        vec![r#"(x:1 :note/text "kept")"#],
        "the primary holds the note written with no layer, and not the session's"
    );
    assert_eq!(
        answers(
            &mut analyzer,
            branch,
            operator,
            "(select (?t :draft/text ?x))"
        )
        .await?,
        Vec::<String>::new(),
        "a draft written into the session writes nothing into the primary"
    );

    // What each row was read from, recorded in the primary, where the
    // branch's select can answer it.
    staged(
        &mut analyzer,
        branch,
        &stack,
        operator,
        "(assert (cfg:seen :seen/layer* :memory))
         (assert (cfg:seen :seen/layer* :session))
         (induce {:when   #{(cfg:seen :seen/layer* ?l)
                            (?t :note/text ?x :in ?l)
                            (unless (?t :seen/in* ?l))}
                  :assert #{(?t :seen/in* ?l)}})
         (induce {:when   #{(cfg:seen :seen/layer* ?l)
                            (?t :draft/text ?x :in ?l)
                            (unless (?t :seen/in* ?l))}
                  :assert #{(?t :seen/in* ?l)}})",
    )
    .await?;
    assert_eq!(
        answers(
            &mut analyzer,
            branch,
            operator,
            "(select (?t :seen/in* ?l))"
        )
        .await?,
        vec![
            "(x:1 :seen/in* :memory)".to_string(),
            "(x:2 :seen/in* :session)".to_string(),
            "(x:3 :seen/in* :session)".to_string(),
        ],
        "each row's layer, bound by :in ?l"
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

/// A view of a draft, for what the live driver shows of one, over the
/// draft's claim in `CONCEPTS`.
const DRAFT_VIEW: &str = r#"
    (concept :draft/line :the xyz.draft/line :as {:html any})
    (view/html (?d :draft/line ?line)
      (?d :draft/text ?x :in :session)
      (?line = [:p ?x]))"#;

/// A write into the session through a bare branch, with no stack, lands in
/// the branch's own overlay. The maintainer decided on 2026-12-01 that
/// this is intended, and not refused. The overlay's sequence moves and
/// the branch's revision does not. A read of the primary, `:in :memory`,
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
        r#"(assert (draft:1 :draft/text "hi" :in :session))"#,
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
            "(select (?d :draft/text ?x :in :memory))",
        )
        .await?,
        Vec::<String>::new(),
        "the primary holds no draft"
    );

    let text = format!("{CONCEPTS}{DRAFT_VIEW}\n(select (?d :draft/line {{:html ?line}}))");
    let checked = check(
        &Analyzer::new()?.with_policies(dialog_html::policies()),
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
/// that same layer. The command binds the layer, so the read is the one
/// layer's value; one whose layer only the head names would read every
/// layer's, one value a layer (R45).
const LAYERED_TOGGLE: &str = "
(concept :grocery/done :the demo.grocery/done :as boolean)
(concept :grocery/toggle :the demo.grocery/toggle :as {:item entity :layer entity})
(induce {:when   #{(_ :grocery/toggle! {:item ?item :layer ?layer})
                   (?layer claim-one {:the :demo.grocery/done :of ?item :is (boolean ?done)})
                   (?done boolean-not ?flipped)}
         :assert #{(?layer claim-one {:the :demo.grocery/done :of ?item :is ?flipped})}})";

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
        "(induce {:assert #{(:session claim-one {:the :demo.grocery/done :of item:1 :is false})}})",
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
        "(:grocery/toggle! {:item item:1 :layer session:})",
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

/// Claims in short names, none naming a layer, and a rule in short names
/// whose head names none either and whose premise reads a title in any
/// layer: each title is echoed. A second rule, of the generic form,
/// pins its head to the primary, `:memory`.
const NOTES: &str = r#"
(concept :note/draft :the xyz.note/draft :as text)
(concept :note/title :the xyz.note/title :as text)
(concept :note/echo :the xyz.note/echo :as text)
(concept :note/kept :the xyz.note/kept :as text)
(induce {:when   #{(?n :note/title ?t)}
         :assert #{(?n :note/echo ?t)}})
(induce {:when   #{(_ claim-one {:the :xyz.note/title :of ?n :is (text ?t)})}
         :assert #{(:memory claim-one {:the :xyz.note/kept :of ?n :is ?t})}})"#;

/// A title of `of` written into the primary, durable.
fn title(of: &str, text: &str) -> String {
    format!(
        r#"(induce {{:assert #{{(:memory claim-one {{:the :xyz.note/title :of {of} :is "{text}"}})}}}})"#
    )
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
        &format!("(select ({of} :note/{name} ?x :in :memory))"),
    )
    .await
}

/// A short-form write names no layer, and lands in the primary,
/// `:memory`, where the engine puts a write that names no layer: a plain
/// asserted fact, `(assert (n:1 :note/draft "primary"))`, and the head of a
/// rule in short names each land there. There is no selected layer to land
/// in. A write naming a session layer, `session:notes`, lands there and
/// creates it, and not in the primary.
async fn lands_a_short_form_write_in_the_primary<E: Writer>(
    branch: &Branch,
    operator: &E,
) -> Result<()> {
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    answers(&mut analyzer, branch, operator, NOTES).await?;
    let stack = branch.stack().perform(operator).await?;
    let notes: dialog_corpus::Entity = "session:notes".parse()?;
    assert!(stack.layer(&notes).is_none(), "no write created it yet");

    staged(
        &mut analyzer,
        branch,
        &stack,
        operator,
        &format!(
            r#"(assert (n:1 :note/draft "primary")) {}
               (induce {{:assert #{{(session:notes claim-one {{:the :xyz.note/draft :of n:2 :is "noted"}})}}}})"#,
            title("n:1", "one")
        ),
    )
    .await?;
    for name in ["draft", "echo", "kept"] {
        assert_eq!(
            in_primary(&mut analyzer, branch, operator, name, "n:1")
                .await?
                .len(),
            1,
            "{name} lands in the primary"
        );
    }
    assert_eq!(
        held_in(&stack, &notes, "xyz.note/draft", "n:2")?,
        [r#"String("noted")"#],
        "a write naming session:notes lands there, and created it"
    );
    assert!(
        in_primary(&mut analyzer, branch, operator, "draft", "n:2")
            .await?
            .is_empty(),
        "and not in the primary"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_lands_a_short_form_write_in_the_primary_on_a_volatile_stack() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    lands_a_short_form_write_in_the_primary(&branch, &operator).await
}

/// On the filesystem provider.
///
/// Native only: the filesystem provider is the native one. In the
/// browser the web run of
/// `it_lands_a_short_form_write_in_the_primary_on_a_volatile_stack`
/// pins the same placement there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_lands_a_short_form_write_in_the_primary_on_a_filesystem_stack() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, branch) = filesystem::branch(root.path()).await?;
    lands_a_short_form_write_in_the_primary(&branch, &operator).await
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
    analyzer.applied(&checked);
    let refusals: Vec<_> = checked.refusals().collect();
    assert!(
        matches!(refusals.as_slice(), [refusal] if refusal.refusal.as_ref().is_some_and(&refused)),
        "{text}: {refusals:?}"
    );
    let stack = branch.stack().perform(operator).await?;
    let (transaction, report) = stage(stack.transaction(), analyzer, &checked, operator).await?;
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
/// is refused as [`Error::Unplaced`], naming a layer and a bound
/// variable; a read keeps `_`.
#[dialog_common::test]
async fn it_refuses_a_write_into_any_layer() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    answers(&mut analyzer, &branch, &operator, NOTES).await?;
    for text in [
        r#"(induce {:assert #{(_ claim-one {:the :xyz.note/draft :of d:1 :is "hi"})}})"#,
        r#"(induce {:retract #{(_ claim-one {:the :xyz.note/draft :of d:1 :is "hi"})}})"#,
        r#"(induce {:when   #{(_ claim-one {:the :xyz.note/title :of ?n :is (text ?t)})}
                    :assert #{(_ claim-one {:the :xyz.note/draft :of ?n :is ?t})}})"#,
    ] {
        refuses_and_writes_nothing(&mut analyzer, &branch, &operator, text, |error| {
            matches!(error, Error::Unplaced(_))
                && [":memory", ":session", "?layer"]
                    .iter()
                    .all(|named| error.to_string().contains(named))
        })
        .await?;
    }
    Ok(())
}

/// A layer named by a constant whose name says it is no layer, `:active`
/// (`active:`, the alias an earlier release had) or `:mail`, is refused
/// as [`Error::UnknownLayer`] when the document is checked, read in a
/// rule's premises, under `(unless …)` or not, or written, rather than when Dialog-DB
/// refuses the rule at install.
#[dialog_common::test]
async fn it_refuses_a_layer_of_no_scheme() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    answers(&mut analyzer, &branch, &operator, NOTES).await?;
    for (text, layer) in [
        (
            r#"(induce {:when   #{(:active claim-one {:the :xyz.note/title :of ?n :is (text ?t)})}
                        :assert #{(?n :note/draft ?t)}})"#,
            "active:",
        ),
        (
            r#"(induce {:when   #{(_ claim-one {:the :xyz.note/title :of ?n :is (text ?t)})
                                  (unless (:active claim-one {:the :xyz.note/echo :of ?n :is (text _)}))}
                        :assert #{(?n :note/draft ?t)}})"#,
            "active:",
        ),
        (
            r#"(induce {:assert #{(:mail claim-one {:the :xyz.note/draft :of d:1 :is "hi"})}})"#,
            "mail:",
        ),
        (
            "(induce {:when    #{(?n :note/title ?t)}
                      :retract #{(:active claim-one {:the :xyz.note/draft :of ?n :is _})}})",
            "active:",
        ),
    ] {
        refuses_and_writes_nothing(
            &mut analyzer,
            &branch,
            &operator,
            text,
            |error| matches!(error, Error::UnknownLayer(_, named) if named == layer),
        )
        .await?;
    }
    Ok(())
}

/// A retraction of whatever a cell holds, `_`, naming no layer, retracts
/// it in the primary, `:memory`, where a short form writes: it is
/// accepted when the document is checked (`tests/engine_rules.rs`,
/// `it_retracts_whatever_a_cell_holds`, runs it).
#[dialog_common::test]
async fn it_accepts_a_retraction_of_a_whole_cell_naming_no_layer() -> Result<()> {
    let analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let text = format!(
        "{NOTES}
         (induce {{:when    #{{(?n :note/title ?t)}}
                   :retract #{{(?n :note/draft _)}}}})"
    );
    let checked = check(&analyzer, &text);
    let refusals: Vec<_> = checked.refusals().collect();
    assert!(refusals.is_empty(), "{refusals:?}");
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
        r#"(assert (x:1 :note/text "x" :in ?l))"#,
        r#"(induce {:when   #{(?t :draft/text ?x)}
                    :assert #{(?t :note/text ?x :in ?l)}})"#,
    ] {
        let checked = check(&analyzer, text);
        analyzer.applied(&checked);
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
        let (_, report) = stage(stack.transaction(), &analyzer, &checked, &operator).await?;
        assert!(
            report.forms[0].refused.is_some() && report.forms[0].did.is_empty(),
            "{text}: {report:?}"
        );
    }
    Ok(())
}
