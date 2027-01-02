//! The election and determination table of
//! `design/notation-integration.md` §3, "What a read elects", one test a
//! row. Each asserts what the read answers (after a second layer's or a
//! second replica's value where that applies) and what follows for a
//! view's row: a value the read elects one of is not part of the row's
//! identity, so a change of it is an `Edit::Set` in place, and a second
//! value written concurrently never makes a subscription fail.

#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context, Result, bail};
use dialog_corpus::Changes;
use dialog_notation::compiler::check;
use dialog_notation::live::Live;
use dialog_notation::view::leveled::Leveled;
use dialog_notation::view::mount::{Edit, Mount};
use dialog_notation::view::shape::{ShapeError, Subscription, ValueHost};
use dialog_notation::{Analyzer, Error, LeftOut, Step, stage};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_peer::{Peer, Session};
use dialog_query::definition::{Definition, Lowered, Pick};
use dialog_query::{ConceptConclusion, ConceptQuery, Statement};
use dialog_repository::helpers::fail_recursion;
use dialog_repository::{Branch, LayerDeclaration, LayerType, Stack};
use dialog_storage::provider::storage::VolatileSpace;

#[path = "support/elects.rs"]
mod elects;
use elects::elects;

#[path = "support/asking.rs"]
mod asking;
use asking::asking;

type Operator = Peer<VolatileSpace, Session>;

/// A replica: a branch, a stack over it with two durable layers,
/// `memory:a` and `memory:b`, and the analyzer of what was submitted.
struct Replica {
    operator: Operator,
    branch: Branch,
    stack: Stack,
    analyzer: Analyzer,
}

impl Replica {
    /// One replica, `text` installed.
    async fn open(text: &str) -> Result<Self> {
        let mut replicas = Self::open_many(&["main"], text).await?;
        replicas.pop().context("a replica")
    }

    /// A replica on each branch `names` names, of one repository, each
    /// with `text` installed.
    async fn open_many(names: &[&str], text: &str) -> Result<Vec<Self>> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let mut opened = Vec::new();
        for name in names {
            let branch = repo.branch(*name).open().perform(&operator).await?;
            branch
                .transaction()
                .assert(LayerDeclaration::new(
                    "memory:a".parse()?,
                    LayerType::Branch,
                ))
                .assert(LayerDeclaration::new(
                    "memory:b".parse()?,
                    LayerType::Branch,
                ))
                .commit()
                .publish()
                .perform(&operator)
                .await?;
            branch.refresh(&operator).await?;
            let stack = branch.stack().perform(&operator).await?;
            let mut replica = Replica {
                operator: operator.clone(),
                branch,
                stack,
                analyzer: Analyzer::new()?.with_policies(dialog_html::policies()),
            };
            replica.write(text).await?;
            opened.push(replica);
        }
        Ok(opened)
    }

    /// `text` checked and committed through the stack.
    async fn write(&mut self, text: &str) -> Result<()> {
        let checked = check(&self.analyzer, text);
        if let Some(refused) = checked.refusals().next() {
            bail!("{text}: {}", refused.message);
        }
        let (transaction, _) = stage(
            self.stack.transaction(),
            &self.analyzer,
            &checked,
            &self.operator,
        )
        .await?;
        self.analyzer.applied(&checked);
        transaction
            .commit()
            .publish()
            .perform(&self.operator)
            .await?;
        self.branch.refresh(&self.operator).await?;
        Ok(())
    }

    /// The rule `text`, which a commit here refuses, as it arrives from a peer.
    async fn receive(&mut self, text: &str) -> Result<()> {
        let refused = self.write(text).await.expect_err("a commit refuses it");
        assert!(
            format!("{refused:#}").contains("closes-cycle: "),
            "{refused:#}"
        );
        let checked = check(&self.analyzer, text);
        let mut arriving = Changes::new();
        for step in checked.steps() {
            match step {
                Step::Deduce(rule) => rule.rule.clone().assert(&mut arriving),
                _ => bail!("{text}: only a rule arrives here"),
            }
        }
        dialog_repository::arrive(&self.branch, &self.operator, arriving).await?;
        self.branch.refresh(&self.operator).await?;
        self.analyzer.applied(&checked);
        Ok(())
    }

    /// The rows `select` answers, sorted.
    async fn rows(&self, select: &str) -> Result<Vec<String>> {
        Ok(self.warned(select).await?.0)
    }

    /// The rows `select` answers, sorted, and what is said of what its
    /// read left out.
    async fn warned(&self, select: &str) -> Result<(Vec<String>, Vec<String>)> {
        let checked = check(&self.analyzer, select);
        if let Some(refused) = checked.refusals().next() {
            bail!("{select}: {}", refused.message);
        }
        let mut rows = Vec::new();
        let answers = dialog_notation::answer(&self.stack, &checked, &self.operator).await;
        for form in answers.forms {
            let answered = form.answered?;
            rows.extend(answered.iter().map(ToString::to_string));
        }
        rows.sort();
        let warned = answers.diagnostics.into_iter();
        Ok((rows, warned.map(|warning| warning.message).collect()))
    }

    /// `select`, kept current.
    fn standing(&self, select: &str) -> Result<dialog_notation::live::Standing> {
        let checked = check(&self.analyzer, select);
        let [Step::Query(query)] = checked.steps() else {
            bail!("{select}: a query");
        };
        Ok(Live::over(self.stack.clone()).standing(&**query)?)
    }

    /// `select`, a select of a shaped rule's value, subscribed.
    fn watch(&self, select: &str) -> Result<Watched> {
        let checked = check(&self.analyzer, select);
        let subscription = Subscription::edits(&self.analyzer, &checked)?
            .into_iter()
            .next()
            .with_context(|| format!("{select} is subscribed"))?;
        let leveled = Live::over(self.stack.clone()).watch(&subscription)?;
        let mount = Mount::new(leveled.chains().to_vec())?;
        let host = subscription.shaped.host();
        Ok(Watched {
            subscription,
            leveled,
            mount,
            host,
        })
    }

    /// This replica pulls `from`.
    async fn pull(&mut self, from: &Replica) -> Result<()> {
        self.branch
            .set_upstream(&from.branch)
            .perform(&self.operator)
            .await?;
        self.branch
            .pull(dialog_repository::Download::MinimalRanges)
            .perform(&self.operator)
            .await?;
        self.stack = self.branch.stack().perform(&self.operator).await?;
        Ok(())
    }
}

/// A subscription and the value its edits fold to.
struct Watched {
    subscription: Subscription,
    leveled: Leveled,
    mount: Mount,
    host: ValueHost,
}

impl Watched {
    /// The edits of what changed since the last poll, folded in.
    async fn poll(&mut self, replica: &Replica) -> Result<Vec<Edit>> {
        let frame = self.leveled.poll(&replica.operator).await?;
        let edits = self.mount.apply(frame)?;
        self.host.apply(&edits)?;
        Ok(edits)
    }

    /// The value the edits fold to.
    fn value(&self) -> String {
        self.host
            .value()
            .map(|value| value.to_string())
            .unwrap_or_default()
    }

    /// The identity of the repeat's rows.
    fn identity(&self) -> Vec<String> {
        self.subscription.shaped.parts[1].identity.clone()
    }
}

/// Whether every edit of `edits` sets a hole in place, and there is one.
fn set_in_place(edits: &[Edit]) -> bool {
    !edits.is_empty() && edits.iter().all(|edit| matches!(edit, Edit::Set { .. }))
}

/// The refusal `text` meets at the check, after `claims`.
fn refusal(text: &str) -> Result<Option<Error>> {
    let analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    Ok(check(&analyzer, text)
        .refusals()
        .find_map(|diagnostic| diagnostic.refusal.clone()))
}

/// A board of todos, each todo's status an unstarred claim, unrestricted
/// to any layer.
const STATUS: &str = r#"
(concept :board/name :the app.board/name :as text)
(concept :board/todo :the app.board/todo :as entity)
(concept :todo/status :the app.todo/status :as text)
(concept :todo/route :the app.todo/route :as entity)
(concept :board/view :the app.board/view :as any)
(assert (b:1 :board/name "Home"))
(assert (b:1 :board/todo* t:1))"#;

/// What [`elects`] makes of a select of a status `:in _`.
const ELECTED: &str = "(select [?t ?s] (_ claim-one {:the :app.todo/status :of ?t :is (text ?s)}))";

/// Unstarred claim, read as a rule stored by 0.5 reads it (`:in _` before it
/// read any layer): one value a subject, elected
/// across every layer the read sees by `last`, then the ordinary tie-break. Each
/// durable layer's claims stand by that layer's own edition (no common
/// standing across layers yet, `design/notation-integration.md` L14), so
/// `"todo"` in `memory:a` and `"done"` in `memory:b`, each at its layer's
/// first edition, are one row by the tie-break, whichever was written
/// first; a status written again in the winner's layer is newer there,
/// and wins, and the row's status is `set` in place. The view's value is
/// the select's answer: a shape reads the bare claim through the engine's
/// cross-layer election, not a scan of each layer, which would fold two
/// statuses into the row's hole (a debug build fails on that,
/// `Leveled::one`).
#[dialog_common::test]
async fn an_unstarred_claim_read_bare_elects_one_value_across_layers() -> Result<()> {
    let mut replica = Replica::open(&elects(
        "",
        &format!(
            "{STATUS}
(rule (deduce (?b :board/view {{:name ?n :todos [... (distinct {{:id ?t :status ?s}})]}}))
  (?b :board/name ?n)
  (?b :board/todo* ?t)
  (?t :todo/status ?s :in _))"
        ),
    ))
    .await?;
    replica
        .write(r#"(assert (t:1 :todo/status "todo" :in memory:a))"#)
        .await?;
    replica
        .write(r#"(assert (t:1 :todo/status "done" :in memory:b))"#)
        .await?;
    let rows = replica.rows(ELECTED).await?;
    let [row] = rows.as_slice() else {
        bail!("one row a subject: {rows:?}");
    };
    let (won, layer) = if row.contains("\"todo\"") {
        ("todo", "memory:a")
    } else {
        ("done", "memory:b")
    };
    let mut watched = replica.watch("(select (b:1 :board/view ?v :in _))")?;
    assert_eq!(watched.identity(), ["t"]);
    watched.poll(&replica).await?;
    assert_eq!(
        watched.value(),
        format!(r#"{{:name "Home" :todos [{{:id t:1 :status "{won}"}}]}}"#)
    );
    replica
        .write(&format!(
            r#"(assert (t:1 :todo/status "later" :in {layer}))"#
        ))
        .await?;
    assert_eq!(replica.rows(ELECTED).await?, [r#"[t:1 "later"]"#]);
    let edits = watched.poll(&replica).await?;
    assert!(set_in_place(&edits), "{edits:?}");
    assert_eq!(
        watched.value(),
        r#"{:name "Home" :todos [{:id t:1 :status "later"}]}"#
    );
    Ok(())
}

/// Unstarred claim, read `:in ?layer` with the layer free: one value a
/// layer, many a subject (R45, the maintainer, 2026-12-19, superseding
/// 2026-12-13's refusal), accepted where a set holds them, whatever order
/// the premises are written in. Bound by another premise, written before
/// or after it, the read is one value and accepted too. A starred read,
/// `:todo/status*`, is of every value of each layer, and is accepted where a
/// set holds them. (`layer_cardinality.rs` pins what each answers, and
/// the refusal of a single-valued place fed by every layer's value.)
#[dialog_common::test]
fn an_unstarred_claim_read_in_a_free_layer_reads_every_layers_value() -> Result<()> {
    for body in [
        "(?b :board/todo* ?t) (?t :todo/status ?s :in ?layer)",
        "(?t :todo/status ?s :in ?layer) (?b :board/todo* ?t)",
    ] {
        let refused = refusal(&format!(
            "{STATUS}\n(rule (deduce (?b :board/view {{:name ?n :todos [... (distinct {{:id ?t :status ?s}})]}})) (?b :board/name ?n) {body})"
        ))?;
        assert!(refused.is_none(), "{body}: {refused:?}");
    }
    for body in [
        "(?t :todo/route ?layer) (?t :todo/status ?s :in ?layer)",
        "(?t :todo/status ?s :in ?layer) (?t :todo/route ?layer)",
    ] {
        let refused = refusal(&format!(
            "{STATUS}\n(rule (deduce (?b :board/view {{:name ?n :todos [... (distinct {{:id ?t :status ?s}})]}})) (?b :board/name ?n) (?b :board/todo* ?t) {body})"
        ))?;
        assert!(refused.is_none(), "{body}: {refused:?}");
    }
    // What does not bind the layer: another single-valued read in the same
    // free layer, a premise that must not hold, or the head naming it.
    // Each leaves the layer to range over every layer, one row a layer,
    // which a set or a starred concept holds.
    for text in [
        "(rule (deduce (?b :board/view {:name ?n :todos [... (distinct {:status ?s :route ?r})]})) (?b :board/name ?n) (?b :board/todo* ?t) (?t :todo/status ?s :in ?layer) (?t :todo/route ?r :in ?layer))",
        "(rule (deduce (?b :board/view {:name ?n :todos [... (distinct {:status ?s})]})) (?b :board/name ?n) (?b :board/todo* ?t) (?t :todo/status ?s :in ?layer) (unless (?t :todo/route ?layer)))",
        "(concept :todo/per-layer :the app.todo/per-layer :as {:layer any :status text})
         (rule (deduce (?t :todo/per-layer* {:status ?s :layer ?layer})) (?t :todo/status ?s :in ?layer))",
    ] {
        let refused = refusal(&format!("{STATUS}\n{text}"))?;
        assert!(refused.is_none(), "{text}: {refused:?}");
    }
    let starred = refusal(&format!(
        "{STATUS}\n(rule (deduce (?b :board/view {{:name ?n :todos [... (distinct {{:id ?t :status ?s}})]}})) (?b :board/name ?n) (?b :board/todo* ?t) (?t :todo/status* ?s :in ?layer))"
    ))?;
    assert!(starred.is_none(), "{starred:?}");
    Ok(())
}

/// Only a premise that produces the layer binds it: a fact read naming it
/// elsewhere than as its layer, a formula's output, or an equality whose
/// other side is produced. A type premise, a check-only equality between
/// two free layers, and a starred read's own `:in` produce nothing: a
/// starred read in a free layer ranges over every layer holding a match,
/// so `(?t :todo/tag* _ :in ?layer) (?t :todo/status ?s :in ?layer)`
/// reads the status of every layer holding a tag, one row a layer. A
/// starred concept holds each, so each is accepted (R45); bound, the
/// read is one value, accepted as well.
#[dialog_common::test]
fn only_a_premise_producing_the_layer_binds_it() -> Result<()> {
    let tags = format!("{STATUS}\n(concept :todo/tag :the app.todo/tag :as text)");
    for body in [
        "(entity ?layer) (?t :todo/status ?s :in ?layer)",
        "(?t :todo/status ?s :in ?layer) (?t :todo/route ?r :in ?other) (?layer = ?other)",
        "(?t :todo/tag* _ :in ?layer) (?t :todo/status ?s :in ?layer)",
        "(?t :todo/status ?s :in ?layer) (?t :todo/tag* _ :in ?layer)",
    ] {
        let refused = refusal(&format!(
            "{tags}\n(concept :todo/seen :the app.todo/seen :as {{:status text}})
                     (rule (deduce (?t :todo/seen* {{:status ?s}})) {body})"
        ))?;
        assert!(refused.is_none(), "{body}: {refused:?}");
    }
    for body in [
        "(?t :todo/route ?r) (?layer = ?r) (?t :todo/status ?s :in ?layer)",
        "(?t :todo/status ?s :in ?layer) (?r = ?layer) (?t :todo/route ?r)",
    ] {
        let refused = refusal(&format!(
            "{tags}\n(concept :todo/seen :the app.todo/seen :as {{:status text}})
                     (rule (deduce (?t :todo/seen* {{:status ?s}})) {body})"
        ))?;
        assert!(refused.is_none(), "{body}: {refused:?}");
    }
    Ok(())
}

/// A read does not bind its own layer: not by naming the layer as its own
/// value, `(?t :todo/route ?layer :in ?layer)`, nor through an equality
/// that leads back to it, `(?t :todo/route ?r :in ?layer) (?r = ?layer)`.
/// Either way the layer is free until the read has run in it, so the read
/// ranges over every layer, one row a layer. A value read `(option ?r)`
/// may be absent and does not produce `?r`: a read `:in ?r` would range
/// over every layer where it is. Each is one value a layer, held by the
/// starred concept, and accepted (R45).
#[dialog_common::test]
fn a_read_does_not_bind_its_own_layer() -> Result<()> {
    for (body, relation, layer) in [
        (
            "(?t :todo/route ?layer :in ?layer) (?t :todo/status ?s)",
            "app.todo/route",
            "layer",
        ),
        (
            "(?t :todo/status ?s) (?t :todo/route ?layer :in ?layer)",
            "app.todo/route",
            "layer",
        ),
        (
            "(?t :todo/route ?r :in ?layer) (?r = ?layer) (?t :todo/status ?s)",
            "app.todo/route",
            "layer",
        ),
        (
            "(?layer = ?r) (?t :todo/status ?s) (?t :todo/route ?r :in ?layer)",
            "app.todo/route",
            "layer",
        ),
        (
            "(?t :todo/route (option ?r)) (?t :todo/status ?s :in ?r)",
            "app.todo/status",
            "r",
        ),
        (
            "(?t :todo/status ?s :in ?r) (?t :todo/route (option ?r))",
            "app.todo/status",
            "r",
        ),
    ] {
        let refused = refusal(&format!(
            "{STATUS}\n(concept :todo/seen :the app.todo/seen :as {{:status text}})
                       (rule (deduce (?t :todo/seen* {{:status ?s}})) {body})"
        ))?;
        assert!(
            refused.is_none(),
            "{body} ({relation} in ?{layer}): {refused:?}"
        );
    }
    // The same reads with the layer produced by another read stay
    // accepted: the route read in the primary binds the layer the status
    // is read in, and an optional read beside a required one of the same
    // variable leaves it produced by the required one.
    for body in [
        "(?t :todo/route ?layer) (?t :todo/status ?s :in ?layer)",
        "(?t :todo/route ?r) (?r = ?layer) (?t :todo/status ?s :in ?layer)",
        "(?t :todo/route ?r) (?t :todo/route (option ?r)) (?t :todo/status ?s :in ?r)",
    ] {
        let refused = refusal(&format!(
            "{STATUS}\n(concept :todo/seen :the app.todo/seen :as {{:status text}})
                       (rule (deduce (?t :todo/seen* {{:status ?s}})) {body})"
        ))?;
        assert!(refused.is_none(), "{body}: {refused:?}");
    }
    Ok(())
}

/// Unstarred claim, read `:in ?layer` with the layer bound by another
/// premise (L8): the one value of that layer, so it is determined by the
/// subject once the routing read is; the row is the todo's, and a route
/// moved to the other layer is a `set` of the status in place.
#[dialog_common::test]
async fn an_unstarred_claim_read_in_a_bound_layer_elects_that_layers_value() -> Result<()> {
    let mut replica = Replica::open(&format!(
        "{STATUS}
(rule (deduce (?b :board/view {{:name ?n :todos [... (distinct {{:id ?t :status ?s}})]}}))
  (?b :board/name ?n)
  (?b :board/todo* ?t)
  (?t :todo/route ?layer)
  (?t :todo/status ?s :in ?layer))"
    ))
    .await?;
    replica
        .write(
            r#"(assert (t:1 :todo/status "todo" :in memory:a))
               (assert (t:1 :todo/route memory:a))"#,
        )
        .await?;
    replica
        .write(r#"(assert (t:1 :todo/status "done" :in memory:b))"#)
        .await?;
    assert_eq!(
        replica
            .rows("(select (t:1 :todo/status ?s :in memory:a))")
            .await?,
        [r#"(t:1 :todo/status "todo")"#]
    );
    let mut watched = replica.watch("(select (b:1 :board/view ?v))")?;
    assert_eq!(watched.identity(), ["t"]);
    watched.poll(&replica).await?;
    assert_eq!(
        watched.value(),
        r#"{:name "Home" :todos [{:id t:1 :status "todo"}]}"#
    );
    replica.write("(assert (t:1 :todo/route memory:b))").await?;
    let edits = watched.poll(&replica).await?;
    assert!(set_in_place(&edits), "{edits:?}");
    assert_eq!(
        watched.value(),
        r#"{:name "Home" :todos [{:id t:1 :status "done"}]}"#
    );
    Ok(())
}

/// Unstarred claim written by two replicas at once: once each has the
/// other's, one value a subject, the same on both, by `last` and the
/// ordinary tie-break; the subscription on each keeps working, and the
/// other's value arriving is a `set` in place.
#[dialog_common::test]
async fn an_unstarred_claim_written_by_two_replicas_elects_one_value_on_both() -> Result<()> {
    let view = format!(
        "{STATUS}
(rule (deduce (?b :board/view {{:name ?n :todos [... (distinct {{:id ?t :status ?s}})]}}))
  (?b :board/name ?n)
  (?b :board/todo* ?t)
  (?t :todo/status ?s))"
    );
    let mut replicas = Replica::open_many(&["here", "there"], &view).await?;
    let (Some(mut there), Some(mut here)) = (replicas.pop(), replicas.pop()) else {
        bail!("two replicas");
    };
    here.write(r#"(assert (t:1 :todo/status "todo"))"#).await?;
    there.pull(&here).await?;
    let mut on_here = here.watch("(select (b:1 :board/view ?v))")?;
    on_here.poll(&here).await?;
    here.write(r#"(assert (t:1 :todo/status "doing"))"#).await?;
    there.write(r#"(assert (t:1 :todo/status "done"))"#).await?;
    on_here.poll(&here).await?;
    here.pull(&there).await?;
    there.pull(&here).await?;
    let (rows_here, rows_there) = (
        here.rows("(select (?t :todo/status ?s))").await?,
        there.rows("(select (?t :todo/status ?s))").await?,
    );
    assert_eq!(rows_here.len(), 1, "{rows_here:?}");
    assert_eq!(rows_here, rows_there, "one value on both");
    let mut on_here = here.watch("(select (b:1 :board/view ?v))")?;
    let mut on_there = there.watch("(select (b:1 :board/view ?v))")?;
    on_here.poll(&here).await?;
    on_there.poll(&there).await?;
    assert_eq!(on_here.value(), on_there.value(), "one value on both");
    Ok(())
}

/// A field a concept elects by its greatest value, `(max ?rank)` (A3):
/// one record a subject, the winner's, whole. Pinned with the view
/// consequence by `conformance.rs`,
/// `it_sets_an_elected_title_in_place_when_it_is_renamed_or_its_layer_hidden`;
/// here, the answer. A layer elected by a variant of its own, `:in (max
/// ?layer)`, is not built, and is refused at the check.
#[dialog_common::test]
async fn a_field_elected_by_its_greatest_value_is_one_record_a_subject() -> Result<()> {
    let replica = Replica::open(
        r#"
(concept :todo/title :the app.todo/title :as text)
(concept :todo/rank :the app.todo/rank :as integer)
(concept :todo/best :the app.todo/best :as {:rank any :title any})
(rule (deduce (?t :todo/best {:rank (max ?rank) :title ?title}))
  (?t :todo/title ?title :in ?layer)
  (?layer :todo/rank ?rank))
(assert (memory:a :todo/rank 1))
(assert (memory:b :todo/rank 2))
(assert (t:1 :todo/title "Base" :in memory:a))
(assert (t:1 :todo/title "Draft" :in memory:b))"#,
    )
    .await?;
    let rows = replica
        .rows("(select (?t :todo/best {:title ?title}))")
        .await?;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert!(rows[0].contains("\"Draft\""), "{rows:?}");
    let refused = refusal(
        r#"(concept :todo/title :the app.todo/title :as text)
(concept :todo/view :the app.todo/view :as {:html any})
(rule (deduce (?t :todo/view {:html [:p ?title]})) (?t :todo/title ?title :in (max ?layer)))"#,
    )?;
    assert!(
        matches!(&refused, Some(Error::Unbuilt(_, what)) if what.contains("layer")),
        "`:in (max ?layer)` is not built: {refused:?}"
    );
    Ok(())
}

/// A field a concept elects by its least value, `(min ?rank)`, as it
/// may by its greatest (A3, extended 2026-12-13, coordinator call, to
/// confirm): one record a subject, the least-ranked candidate's, whole;
/// read by a rule's head and a view's; and the same on two replicas that
/// each wrote one candidate. A record electing by two fields, one by
/// `max` and one by `min`, is refused.
#[dialog_common::test]
async fn a_field_elected_by_its_least_value_is_one_record_a_subject() -> Result<()> {
    let least = r#"
(concept :todo/title :the app.todo/title :as text)
(concept :todo/rank :the app.todo/rank :as integer)
(concept :todo/shown :the app.todo/shown :as {:title text})
(concept :todo/page :the app.todo/page :as {:html any})
(concept :todo/first :the app.todo/first :as {:rank any :title any})
(rule (deduce (?t :todo/first {:rank (min ?rank) :title ?title}))
  (?t :todo/title ?title :in ?layer)
  (?layer :todo/rank ?rank))
(rule (deduce (?t :todo/shown {:title ?title})) (?t :todo/first {:title ?title}))
(view/html (?t :todo/page [:p ?title]) (?t :todo/first {:title ?title}))
(assert (memory:a :todo/rank 1))
(assert (memory:b :todo/rank 2))"#;
    let mut replica = Replica::open(least).await?;
    replica
        .write(
            r#"(assert (t:1 :todo/title "Base" :in memory:a))
(assert (t:1 :todo/title "Draft" :in memory:b))"#,
        )
        .await?;
    let rows = replica
        .rows("(select (?t :todo/first {:title ?title}))")
        .await?;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert!(rows[0].contains("\"Base\""), "the least rank: {rows:?}");
    assert_eq!(
        replica
            .rows("(select (t:1 :todo/shown {:title ?title}))")
            .await?,
        [r#"(t:1 :todo/shown {:title "Base"})"#]
    );
    let mut page = replica.watch("(select (t:1 :todo/page ?v))")?;
    page.poll(&replica).await?;
    assert_eq!(page.value(), r#"{:html [:p "Base"]}"#);

    let mut replicas = Replica::open_many(&["here", "there"], least).await?;
    let (Some(mut there), Some(mut here)) = (replicas.pop(), replicas.pop()) else {
        bail!("two replicas");
    };
    here.write(r#"(assert (t:1 :todo/title "Draft" :in memory:b))"#)
        .await?;
    there
        .write(r#"(assert (t:1 :todo/title "Base" :in memory:a))"#)
        .await?;
    here.pull(&there).await?;
    there.pull(&here).await?;
    let select = "(select (?t :todo/first {:title ?title}))";
    let (on_here, on_there) = (here.rows(select).await?, there.rows(select).await?);
    assert_eq!(on_here, on_there, "one record on both");
    assert!(
        on_here.len() == 1 && on_here[0].contains("\"Base\""),
        "{on_here:?}"
    );

    let refused = refusal(
        r#"(concept :todo/title :the app.todo/title :as text)
(concept :todo/rank :the app.todo/rank :as integer)
(rule (deduce (?t :todo/odd {:hi (max ?rank) :lo (min ?low) :title ?title}))
  (?t :todo/title ?title :in ?layer)
  (?layer :todo/rank ?rank)
  (?layer :todo/rank ?low))"#,
    )?;
    assert!(
        matches!(&refused, Some(Error::Refused(why)) if why.contains("both elect")),
        "{refused:?}"
    );
    Ok(())
}

/// A board's scores, many a board, and the relations the heads below
/// write.
const SCORES: &str = r#"
(concept :board/name :the app.board/name :as text)
(concept :board/score :the app.board/score :as integer)
(concept :board/best :the app.board/best :as {:best any})
(concept :board/page :the app.board/page :as {:html any})
(concept :board/shown :the app.board/shown :as {:best any})
(concept :board/top-page :the app.board/top-page :as {:html any})
(concept :board/high :the app.board/high :as {:best any})
(concept :board/high-page :the app.board/high-page :as {:html any})
(concept :board/top :the app.board/top :as {:best any})
(assert (b:1 :board/name "Home"))
(assert (b:1 :board/score* 1))
(assert (b:1 :board/score* 3))"#;

/// The remedies `ShapeError::Undetermined` names are the ones a head
/// accepts, and each runs. A score of a board's many shown bare in a
/// concept's, a plain rule's or a view's head is refused, naming a
/// concept electing by `(max ?x)`, a read of a relation holding one
/// value, a read electing by `(max ?x)` or `(min ?x)` where ?x is read,
/// and a repeat. Each runs in each head: the `(max ?x)` concept read in
/// a rule's head and in a view's, the `(max ?x)` read in a rule's
/// premises and a view's, and a repeat in a concept's, a rule's and a
/// view's. `(min ?x)` is named beside `(max ?x)`. What the values gather
/// into is named too, and accepted where the message is raised: their
/// count, `(count ?x)`, in every head, and their set, `(distinct ?x)`,
/// in every head but markup, where a set is refused,
/// `ShapeError::Unspread`. A spread is named as each place takes it, and each is accepted where the message is raised:
/// in markup an element a row, `[:ul ... (distinct [:li ?x])]` (a spread of the
/// bare value there is refused, `ShapeError::Unelemented`), and
/// elsewhere the value, `[... (distinct ?x)]`.
#[dialog_common::test]
async fn the_remedies_an_undetermined_head_names_are_accepted_and_run() -> Result<()> {
    for head in [
        "(rule (deduce (?b :board/top {:best ?x})) (?b :board/name _) (?b :board/score* ?x))",
        "(rule (deduce (?b :board/best {:best ?x})) (?b :board/name _) (?b :board/score* ?x))",
        "(rule (deduce (?b :board/page {:html [:p ?x]})) (?b :board/name _) (?b :board/score* ?x))",
        "(view/html (?b :board/page [:p ?x]) (?b :board/name _) (?b :board/score* ?x))",
    ] {
        // A markup head: `{:html [:p ?x]}` in a rule, `[:p ?x]` in a view.
        let markup = head.contains("[:p ?x]");
        let refused = refusal(&format!("{SCORES}\n{head}"))?;
        assert!(
            matches!(&refused, Some(Error::Shape(ShapeError::Undetermined(hole))) if hole == "x"),
            "{head}: {refused:?}"
        );
        let message = refused.map(|error| error.to_string()).unwrap_or_default();
        for named in [
            "(max ?x)",
            "(min ?x)",
            "[:ul ... (distinct [:li ?x])]",
            "[... (distinct ?x)]",
        ] {
            assert!(message.contains(named), "{head}: names {named}: {message}");
        }
        // A rule keeps each of them under a star, as the message says.
        assert!(message.contains("with a star"), "{head}: {message}");
        if !markup {
            let every = head.replace(" {:best", "* {:best");
            assert_eq!(refusal(&format!("{SCORES}\n{every}"))?, None, "{every}");
        }
        // The spread the message names for the place ?x stands in is
        // accepted there.
        let (spread, elsewhere) = match markup {
            true => (
                head.replace("[:p ?x]", "[:ul ... (distinct [:li ?x])]"),
                head.replace("[:p ?x]", "[:ul ... (distinct ?x)]"),
            ),
            false => (head.replace("?x})", "[... (distinct ?x)]})"), String::new()),
        };
        assert_eq!(refusal(&format!("{SCORES}\n{spread}"))?, None, "{spread}");
        if !elsewhere.is_empty() {
            let refused = refusal(&format!("{SCORES}\n{elsewhere}"))?;
            assert!(
                matches!(&refused, Some(Error::Shape(ShapeError::Unelemented(_)))),
                "{elsewhere}: {refused:?}"
            );
        }
        // What the values gather into is named, and accepted where the
        // message is raised: the count anywhere, the set outside markup;
        // in markup a set is refused, `ShapeError::Unspread`, naming the
        // spread and the count.
        for named in ["(count ?x)", "(distinct ?x)"] {
            assert!(message.contains(named), "{head}: names {named}: {message}");
        }
        let gathered = |word: &str| match markup {
            true => head.replace("[:p ?x]", &format!("[:p ({word} ?x)]")),
            false => head.replace("?x})", &format!("({word} ?x)}})")),
        };
        assert_eq!(
            refusal(&format!("{SCORES}\n{}", gathered("count")))?,
            None,
            "{}",
            gathered("count")
        );
        let set = refusal(&format!("{SCORES}\n{}", gathered("distinct")))?;
        match markup {
            true => assert!(
                matches!(&set, Some(Error::Shape(ShapeError::Unspread(said))) if said == "(distinct ?x)"),
                "{}: {set:?}",
                gathered("distinct")
            ),
            false => assert_eq!(set, None, "{}", gathered("distinct")),
        }
        assert!(
            !message.contains("(list "),
            "{head}: does not name (list: {message}"
        );
        // Each gathered remedy accepted runs: the board's two scores, 1
        // and 3, counted and gathered into their set.
        let words: &[(&str, &str)] = match markup {
            true => &[("count", "[:p 2]")],
            false => &[("count", "2"), ("distinct", "#{1 3}")],
        };
        for (word, value) in words {
            let accepted = gathered(word);
            let replica = Replica::open(&format!("{SCORES}\n{accepted}")).await?;
            let relation = accepted
                .split_whitespace()
                .find(|part| part.starts_with(':'))
                .ok_or_else(|| anyhow::anyhow!("a relation: {accepted}"))?
                .to_string();
            let select = format!("(select (b:1 {relation} ?v))");
            let mut watched = replica.watch(&select)?;
            watched.poll(&replica).await?;
            let field = match markup {
                true => ":html",
                false => ":best",
            };
            let expected = format!("{{{field} {value}}}");
            assert_eq!(watched.value(), expected, "{accepted}: kept standing");
            let rows = replica.rows(&select).await?;
            assert_eq!(rows.len(), 1, "{accepted}: {rows:?}");
            assert!(
                rows[0].ends_with(&format!("{expected})")),
                "{accepted}: {rows:?}"
            );
        }
    }

    let replica = Replica::open(&format!(
        "{SCORES}
(rule (deduce (?b :board/top {{:best (max ?x)}})) (?b :board/name _) (?b :board/score* ?x))
(concept :board/low :the app.board/low :as {{:best any}})
(rule (deduce (?b :board/low {{:best (min ?x)}})) (?b :board/name _) (?b :board/score* ?x))
(rule (deduce (?b :board/best {{:best [... (distinct ?x)]}})) (?b :board/name _) (?b :board/score* ?x))
(view/html (?b :board/page [:ul ... (distinct [:li ?x])]) (?b :board/name _) (?b :board/score* ?x))
(rule (deduce (?b :board/shown {{:best ?y}})) (?b :board/top {{:best ?y}}))
(view/html (?b :board/top-page [:p ?y]) (?b :board/top {{:best ?y}}))
(concept :board/every :the app.board/every :as {{:best any}})
(rule (deduce (?b :board/every {{:best [... (distinct ?x)]}})) (?b :board/name _) (?b :board/score* ?x))
(rule (deduce (?b :board/high {{:best ?x}})) (?b :board/name _) (?b :board/score* ?x-each) (?x = (max ?x-each)))
(view/html (?b :board/high-page [:p ?x]) (?b :board/name _) (?b :board/score* ?x-each) (?x = (max ?x-each)))"
    ))
    .await?;
    let top = replica
        .rows("(select (b:1 :board/top {:best ?best}))")
        .await?;
    assert_eq!(top.len(), 1, "one record a board: {top:?}");
    assert!(top[0].contains('3'), "the greatest score: {top:?}");
    assert_eq!(
        replica
            .rows("(select (b:1 :board/low {:best ?best}))")
            .await?,
        ["(b:1 :board/low {:best 1})"],
        "the least score"
    );
    // The `(max ?x)` concept read in a rule's head and a view's: one
    // value a board, the greatest.
    assert_eq!(
        replica
            .rows("(select (b:1 :board/shown {:best ?y}))")
            .await?,
        ["(b:1 :board/shown {:best 3})"]
    );
    let mut top_page = replica.watch("(select (b:1 :board/top-page ?v))")?;
    top_page.poll(&replica).await?;
    assert_eq!(top_page.value(), "{:html [:p 3]}");
    // A repeat in a concept's head: one record a board, a row a score.
    let mut every = replica.watch("(select (b:1 :board/every ?v))")?;
    every.poll(&replica).await?;
    assert_eq!(every.value(), "{:best [1 3]}", "a row a score");

    // A `(max ?x)` read in a rule's premises and a view's: one value a
    // board, the greatest.
    assert_eq!(
        replica
            .rows("(select (b:1 :board/high {:best ?y}))")
            .await?,
        ["(b:1 :board/high {:best 3})"]
    );
    let mut high_page = replica.watch("(select (b:1 :board/high-page ?v))")?;
    high_page.poll(&replica).await?;
    assert_eq!(high_page.value(), "{:html [:p 3]}");

    let mut best = replica.watch("(select (b:1 :board/best ?v))")?;
    best.poll(&replica).await?;
    assert_eq!(best.value(), "{:best [1 3]}", "a row a score");
    let mut page = replica.watch("(select (b:1 :board/page ?v))")?;
    page.poll(&replica).await?;
    assert_eq!(
        page.value(),
        "{:html [:ul [:li 1] [:li 3]]}",
        "a row a score"
    );
    Ok(())
}

/// A read electing in its term, `(?b :board/score* ?x-each) (?x = (max ?x-each))`, asked by
/// a select or read by a rule or a concept rather than a view (V1,
/// 043dd7687): one value a subject, the greatest or the least of the
/// relation's values of it, the subject a constant or in the answer; a
/// relation with no star holds one value, and electing it is refused
/// (`pick_of_one_value.rs`). Before 043dd7687 each of these was refused at the
/// check, `Error::Refused` "(max …) is a fold, and stands only in a
/// field of a head that derives", so no query the check accepted
/// answers otherwise now. A read of no subject, `(_ :board/score* (max
/// ?x))`, is refused as the same read with no election is: a select
/// reports each row of an entity, so it takes no global greatest.
#[dialog_common::test]
async fn a_read_electing_in_its_term_answers_one_value_a_subject_outside_a_view() -> Result<()> {
    let replica = Replica::open(
        r#"(concept :board/score :the app.board/score :as integer)
(concept :board/high :the app.board/high :as {:best integer})
(concept :board/low :the app.board/low :as {:best integer})
(concept :board/peak :the app.board/peak :as {:best integer})
(rule (deduce (?b :board/peak {:best ?x})) (?b :board/score* ?x-each) (?x = (max ?x-each)))
(rule (deduce (?b :board/high {:best ?x})) (?b :board/score* ?x-each) (?x = (max ?x-each)))
(rule (deduce (?b :board/low {:best ?x})) (?b :board/score* ?x-each) (?x = (min ?x-each)))
(assert (b:1 :board/score* 1))
(assert (b:1 :board/score* 3))
(assert (b:2 :board/score* 2))
(assert (b:2 :board/score* 5))"#,
    )
    .await?;
    for (select, answered) in [
        (
            "(select {:x ?x} (b:1 :board/score* ?each) (?x = (max ?each)))",
            vec!["{:x 3}"],
        ),
        (
            "(select {:b ?b :x ?x} (?b :board/score* ?each) (?x = (max ?each)))",
            vec!["{:b b:1 :x 3}", "{:b b:2 :x 5}"],
        ),
        (
            "(select {:b ?b :x ?x} (?b :board/score* ?each) (?x = (min ?each)))",
            vec!["{:b b:1 :x 1}", "{:b b:2 :x 2}"],
        ),
        (
            "(select (?b :board/high {:best ?y}))",
            vec!["(b:1 :board/high {:best 3})", "(b:2 :board/high {:best 5})"],
        ),
        (
            "(select (?b :board/low {:best ?y}))",
            vec!["(b:1 :board/low {:best 1})", "(b:2 :board/low {:best 2})"],
        ),
        (
            "(select (?b :board/peak {:best ?y}))",
            vec!["(b:1 :board/peak {:best 3})", "(b:2 :board/peak {:best 5})"],
        ),
    ] {
        assert_eq!(replica.rows(select).await?, answered, "{select}");
    }
    // Of `_`, any board, it is the greatest of all.
    for (select, answered) in [
        (
            "(select {:x ?x} (_ :board/score* ?each) (?x = (max ?each)))",
            vec!["{:x 5}"],
        ),
        (
            "(select (_ :board/score* 5))",
            vec!["(b:2 :board/score* 5)"],
        ),
    ] {
        assert_eq!(replica.rows(select).await?, answered, "{select}");
    }
    Ok(())
}

/// Starred claim: a collection, every value kept; one row a value, the
/// value part of the row's identity. A root that shows it is refused at
/// the check.
#[dialog_common::test]
async fn a_starred_claim_is_a_collection_of_every_value() -> Result<()> {
    let mut replica = Replica::open(
        r#"
(concept :board/name :the app.board/name :as text)
(concept :board/tag :the app.board/tag :as text)
(concept :board/view :the app.board/view :as any)
(rule (deduce (?b :board/view {:name ?n :tags [... (distinct {:tag ?g})]}))
  (?b :board/name ?n)
  (?b :board/tag* ?g :in _))
(assert (b:1 :board/name "Home"))"#,
    )
    .await?;
    replica
        .write(r#"(assert (b:1 :board/tag* "x" :in memory:a))"#)
        .await?;
    replica
        .write(r#"(assert (b:1 :board/tag* "y" :in memory:b))"#)
        .await?;
    assert_eq!(
        replica
            .rows("(select (?b :board/tag* ?g :in _))")
            .await?
            .len(),
        2
    );
    let mut watched = replica.watch("(select (b:1 :board/view ?v :in _))")?;
    assert_eq!(watched.identity(), ["g"]);
    watched.poll(&replica).await?;
    assert_eq!(
        watched.value(),
        r#"{:name "Home" :tags [{:tag "x"} {:tag "y"}]}"#
    );
    let refused = refusal(
        r#"(concept :board/tag :the app.board/tag :as text)
(concept :board/page :the app.board/page :as {:html any})
(rule (deduce (?b :board/page {:html [:p ?g]})) (?b :board/tag* ?g))"#,
    )?;
    assert!(
        matches!(&refused, Some(Error::Shape(ShapeError::Undetermined(_)))),
        "{refused:?}"
    );
    Ok(())
}

/// A starred claim of a record holds many values a subject: every value
/// is answered, and the value tells rows apart (`determined.rs`,
/// `it_refuses_a_root_showing_a_starred_record`, refuses its root). Many
/// is said with the star of a use alone, for a record as for a scalar.
#[dialog_common::test]
async fn a_starred_claim_of_a_record_keeps_every_value() -> Result<()> {
    let mut replica = Replica::open(
        r#"
(concept :board/name :the app.board/name :as text)
(concept :board/label :the app.board/label :as {:name text})
(concept :board/view :the app.board/view :as any)
(rule (deduce (?b :board/view {:name ?n :labels [... (distinct {:label ?g})]}))
  (?b :board/name ?n)
  (?b :board/label* {:name ?g}))
(assert (b:1 :board/name "Home"))"#,
    )
    .await?;
    replica
        .write(
            r#"(assert (b:1 :board/label* {:name "x"}))
               (assert (b:1 :board/label* {:name "y"}))"#,
        )
        .await?;
    assert_eq!(
        replica
            .rows("(select (?b :board/label* {:name ?g}))")
            .await?
            .len(),
        2
    );
    let watched = replica.watch("(select (b:1 :board/view ?v))")?;
    assert_eq!(watched.identity(), ["g"]);
    Ok(())
}

/// An unstarred concept with one definition: its claim is cardinality
/// one, so a read of it elects one whole record a subject; its fields are
/// determined by the subject, and a change of one is a `set` in place.
#[dialog_common::test]
async fn an_unstarred_concept_of_one_definition_is_one_record_a_subject() -> Result<()> {
    let mut replica = Replica::open(
        r#"
(concept :board/name :the app.board/name :as text)
(concept :board/todo :the app.board/todo :as entity)
(concept :todo/title :the app.todo/title :as text)
(concept :todo/done :the app.todo/done :as boolean)
(concept :board/view :the app.board/view :as any)
(concept :todo/card :the app.todo/card :as {:done boolean :title text})
(rule (deduce (?t :todo/card {:title ?title :done ?done}))
  (?t :todo/title ?title :todo/done ?done))
(rule (deduce (?b :board/view {:name ?n :todos [... (distinct {:id ?t :title ?title :done ?done})]}))
  (?b :board/name ?n)
  (?b :board/todo* ?t)
  (?t :todo/card {:title ?title :done ?done}))
(assert (b:1 :board/name "Home"))
(assert (b:1 :board/todo* t:1))
(assert (t:1 :todo/title "Milk"))
(assert (t:1 :todo/done false))"#,
    )
    .await?;
    assert_eq!(
        replica
            .rows("(select (?t :todo/card {:title ?title}))")
            .await?
            .len(),
        1
    );
    let mut watched = replica.watch("(select (b:1 :board/view ?v))")?;
    assert_eq!(watched.identity(), ["t"]);
    watched.poll(&replica).await?;
    replica.write("(assert (t:1 :todo/done true))").await?;
    let edits = watched.poll(&replica).await?;
    assert!(set_in_place(&edits), "{edits:?}");
    Ok(())
}

/// An unstarred concept with two definitions (A1, no sentinel): two
/// sources of one value a subject, elected whole by the ordinary
/// election, the newer, whichever definition was installed first; with
/// the winner retracted, the other. The answer is pinned in both
/// installation orders by `determined.rs`,
/// `it_elects_one_card_across_two_definitions_of_an_unstarred_concept`;
/// here, the view: the row is the subject's, and the flip is a `set`.
/// A ranked sentinel (A2) is not built and is refused at the check
/// (`determined.rs`, `it_refuses_a_ranked_sentinel_it_does_not_elect_by`).
#[dialog_common::test]
async fn an_unstarred_concept_of_two_definitions_elects_one_whole_record() -> Result<()> {
    let mut replica = Replica::open(
        r#"
(concept :board/name :the app.board/name :as text)
(concept :board/doc :the app.board/doc :as entity)
(concept :doc/imported-title :the app.doc/imported-title :as text)
(concept :doc/edited-title :the app.doc/edited-title :as text)
(concept :board/view :the app.board/view :as any)
(concept :doc/card :the app.doc/card :as {:title text})
(rule (deduce (?d :doc/card {:title ?t})) (?d :doc/imported-title ?t))
(rule (deduce (?d :doc/card {:title ?t})) (?d :doc/edited-title ?t))
(rule (deduce (?b :board/view {:name ?n :docs [... (distinct {:id ?d :title ?t})]}))
  (?b :board/name ?n)
  (?b :board/doc* ?d)
  (?d :doc/card {:title ?t}))
(assert (b:1 :board/name "Home"))
(assert (b:1 :board/doc* doc:1))"#,
    )
    .await?;
    replica
        .write(r#"(assert (doc:1 :doc/imported-title "A"))"#)
        .await?;
    let mut watched = replica.watch("(select (b:1 :board/view ?v))")?;
    assert_eq!(watched.identity(), ["d"]);
    watched.poll(&replica).await?;
    replica
        .write(r#"(assert (doc:1 :doc/edited-title "B"))"#)
        .await?;
    let edits = watched.poll(&replica).await?;
    assert!(set_in_place(&edits), "{edits:?}");
    assert_eq!(
        watched.value(),
        r#"{:name "Home" :docs [{:id doc:1 :title "B"}]}"#
    );
    let rows = replica
        .rows("(select (doc:1 :doc/card {:title ?t}))")
        .await?;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert!(rows[0].contains(r#":doc/card {:title "B"}"#), "{rows:?}");
    Ok(())
}

/// A starred concept: a collection of every record its definitions
/// derive; the record tells rows apart.
#[dialog_common::test]
async fn a_starred_concept_is_a_collection_of_every_record() -> Result<()> {
    let replica = Replica::open(
        r#"
(concept :board/name :the app.board/name :as text)
(concept :doc/imported-title :the app.doc/imported-title :as text)
(concept :doc/edited-title :the app.doc/edited-title :as text)
(concept :board/view :the app.board/view :as any)
(concept :doc/titles :the app.doc/titles :as {:title text})
(rule (deduce (?d :doc/titles* {:title ?t})) (?d :doc/imported-title ?t))
(rule (deduce (?d :doc/titles* {:title ?t})) (?d :doc/edited-title ?t))
(rule (deduce (?b :board/view {:name ?n :titles [... (distinct {:title ?t})]}))
  (?b :board/name ?n)
  (?b :doc/titles* {:title ?t}))
(assert (b:1 :board/name "Home"))
(assert (b:1 :doc/imported-title "A"))
(assert (b:1 :doc/edited-title "B"))"#,
    )
    .await?;
    assert_eq!(
        replica
            .rows("(select (b:1 :doc/titles* {:title ?t}))")
            .await?
            .len(),
        2
    );
    let mut watched = replica.watch("(select (b:1 :board/view ?v))")?;
    assert_eq!(watched.identity(), ["t"]);
    watched.poll(&replica).await?;
    assert_eq!(
        watched.value(),
        r#"{:name "Home" :titles [{:title "A"} {:title "B"}]}"#
    );
    Ok(())
}

/// An optional read of a cardinality-one relation of a determined
/// subject: one value or none, so it is determined; a note added is a
/// `set` of the row's note in place.
#[dialog_common::test]
async fn an_optional_read_of_one_value_a_subject_is_determined() -> Result<()> {
    let mut replica = Replica::open(
        r#"
(concept :board/name :the app.board/name :as text)
(concept :board/todo :the app.board/todo :as entity)
(concept :todo/title :the app.todo/title :as text)
(concept :todo/note :the app.todo/note :as text)
(concept :board/view :the app.board/view :as any)
(rule (deduce (?b :board/view {:name ?n :todos [... (distinct {:id ?t :title ?title :note (option ?note)})]}))
  (?b :board/name ?n)
  (?b :board/todo* ?t)
  (?t :todo/title ?title :todo/note (option ?note)))
(assert (b:1 :board/name "Home"))
(assert (b:1 :board/todo* t:1))
(assert (t:1 :todo/title "Milk"))"#,
    )
    .await?;
    let mut watched = replica.watch("(select (b:1 :board/view ?v))")?;
    assert_eq!(watched.identity(), ["t"]);
    watched.poll(&replica).await?;
    replica.write(r#"(assert (t:1 :todo/note "oat"))"#).await?;
    let edits = watched.poll(&replica).await?;
    assert!(set_in_place(&edits), "{edits:?}");
    Ok(())
}

/// A tree that shows a relation claimed both ways reads the value elected
/// through the name with no star and a row a value through the starred
/// one, in one subscription: the rows are told apart by the value, though
/// the relation is claimed as one as well, and a write through either name
/// changes what each reads.
#[dialog_common::test]
async fn a_tree_reads_one_relation_through_both_its_names() -> Result<()> {
    let one = "(concept :board/tag :the app.board/tag :as text)";
    let many = "(concept :board/tag :the app.board/tag :as text)";
    for claims in [format!("{one} {many}"), format!("{many} {one}")] {
        let mut replica = Replica::open(&format!(
            r#"{claims}
(concept :board/tree :the app.board/tree :as any)
(rule (deduce (?b :board/tree {{:newest ?n :tags [... (distinct {{:tag ?g}})]}}))
  (?b :board/tag ?n)
  (?b :board/tag* ?g))
(assert (b:1 :board/tag* "x"))"#
        ))
        .await?;
        replica.write(r#"(assert (b:1 :board/tag* "y"))"#).await?;
        let select = "(select (b:1 :board/tree ?v))";
        let mut watched = replica.watch(select)?;
        assert_eq!(watched.identity(), ["g"]);
        for (write, tree) in [
            ("", r#"{:newest "y" :tags [{:tag "x"} {:tag "y"}]}"#),
            (
                r#"(assert (b:1 :board/tag "z"))"#,
                r#"{:newest "z" :tags [{:tag "x"} {:tag "z"}]}"#,
            ),
            (
                r#"(assert (b:1 :board/tag* "w"))"#,
                r#"{:newest "w" :tags [{:tag "w"} {:tag "x"} {:tag "z"}]}"#,
            ),
            (
                r#"(retract (b:1 :board/tag "w"))"#,
                r#"{:newest "z" :tags [{:tag "x"} {:tag "z"}]}"#,
            ),
        ] {
            replica.write(write).await?;
            watched.poll(&replica).await?;
            assert_eq!(watched.value(), tree, "{write}");
            assert_eq!(
                replica.rows(select).await?,
                [format!("(b:1 :board/tree {tree})")],
                "{write}"
            );
        }
    }
    Ok(())
}

/// A view's relation holds one page a subject: a starred view is refused
/// at the check, `Error::StarredView` (the maintainer, 2026-12-13). A tree
/// a subject holds several of is a concept whose head holds it. Unstarred,
/// it runs on the same shape machinery as a view, a repeat and all,
/// through select and subscribe: all `view` adds is the page's reading of
/// its markup. Starred, with no repeat inside, each match derives one
/// tree, read by select as any starred concept's record is, and kept by a
/// subscription of that select's query as any select is: no shape is
/// kept for it, each tree is a row, and a tree added is a row added.
#[dialog_common::test]
async fn a_view_holds_one_page_and_a_tree_head_follows_the_star() -> Result<()> {
    let refused = refusal(
        r#"(concept :board/name :the app.board/name :as text)
(concept :board/pages :the app.board/pages :as {:html any})
(view/html (?b :board/pages* ?h) (?b :board/name ?n) (?h = [:p ?n]))"#,
    )?;
    assert!(
        matches!(&refused, Some(Error::StarredView(relation)) if relation.contains("board/pages*")),
        "{refused:?}"
    );
    let replica = Replica::open(
        r#"
(concept :board/name :the app.board/name :as text)
(concept :board/tag :the app.board/tag :as text)
(concept :board/tree :the app.board/tree :as any)
(rule (deduce (?b :board/tree {:name ?n :tags [... (distinct {:tag ?g})]}))
  (?b :board/name ?n)
  (?b :board/tag* ?g))
(assert (b:1 :board/name "Home"))
(assert (b:1 :board/tag* "x"))
(assert (b:1 :board/tag* "y"))"#,
    )
    .await?;
    let mut watched = replica.watch("(select (b:1 :board/tree ?v))")?;
    watched.poll(&replica).await?;
    let tree = r#"{:name "Home" :tags [{:tag "x"} {:tag "y"}]}"#;
    assert_eq!(watched.value(), tree);
    assert_eq!(
        replica.rows("(select (b:1 :board/tree ?v))").await?,
        [format!("(b:1 :board/tree {tree})")]
    );

    // Starred: a concept whose head holds a tree, one a tag, read by
    // select.
    let starred = Replica::open(
        r#"
(concept :board/name :the app.board/name :as text)
(concept :board/tag :the app.board/tag :as text)
(concept :board/chips :the app.board/chips :as {:html any :tag text})
(rule (deduce (?b :board/chips* {:tag ?g :html [:span ?g]}))
  (?b :board/name _)
  (?b :board/tag* ?g))
(assert (b:1 :board/name "Home"))
(assert (b:1 :board/tag* "x"))
(assert (b:1 :board/tag* "y"))"#,
    )
    .await?;
    let rows = starred
        .rows("(select (b:1 :board/chips* {:tag ?g :html ?h}))")
        .await?;
    assert_eq!(rows.len(), 2, "a tree a tag: {rows:?}");
    assert!(
        rows[0].contains(r#"[:span "x"]"#) && rows[1].contains(r#"[:span "y"]"#),
        "{rows:?}"
    );
    let steps = check(&starred.analyzer, "(select (b:1 :board/chips* ?v))")
        .steps()
        .to_vec();
    let [Step::Query(query)] = steps.as_slice() else {
        bail!("a starred tree head keeps no shape: its select is a query: {steps:?}");
    };
    // Subscribed: each tree a row, and a tree added a row added.
    let mut starred = starred;
    let mut watched = starred.stack.subscription(query.select.clone());
    if let Some(rule) = &query.rule {
        watched = watched.with(rule);
    }
    let shown = |watched: &dialog_repository::Subscription<_>| -> Result<Vec<String>> {
        let mut rows = watched
            .results()
            .iter()
            .map(|row| Ok(query.row(row)?.to_string()))
            .collect::<Result<Vec<_>>>()?;
        rows.sort();
        Ok(rows)
    };
    watched.poll(&starred.operator).await?;
    let first = shown(&watched)?;
    assert_eq!(first.len(), 2, "a tree a tag, subscribed: {first:?}");
    assert!(first[0].contains(r#"[:span "x"]"#), "{first:?}");
    starred.write(r#"(assert (b:1 :board/tag* "z"))"#).await?;
    watched.poll(&starred.operator).await?;
    let next = shown(&watched)?;
    assert_eq!(
        next.len(),
        3,
        "the tree of the tag added is a row: {next:?}"
    );
    assert!(next[2].contains(r#"[:span "z"]"#), "{next:?}");
    Ok(())
}

/// Two layers holding one subject's unstarred claim at equal editions,
/// each at its first, break their tie the same way on two replicas, even
/// where the replicas declared the layers in opposite orders and each
/// wrote one layer and received the other: "here" declares `memory:a`
/// then `memory:b`, writes `"todo"` into `a` and receives `b` from
/// "there"; "there" declares `b` then `a`, writes `"done"` into `b` and
/// receives `a`. A stack orders its layers by what the primary declares,
/// so once synced both stand in one order whatever order they were
/// declared in; the election folds the claims by their standing and then
/// the hash of the value, in any order, so two replicas holding the same
/// layers elect the same value.
#[dialog_common::test]
async fn two_layers_at_equal_editions_break_their_tie_alike_on_two_replicas() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let mut replicas = Vec::new();
    for (name, order) in [
        ("here", ["memory:a", "memory:b"]),
        ("there", ["memory:b", "memory:a"]),
    ] {
        let branch = repo.branch(name).open().perform(&operator).await?;
        for layer in order {
            branch
                .transaction()
                .assert(LayerDeclaration::new(layer.parse()?, LayerType::Branch))
                .commit()
                .publish()
                .perform(&operator)
                .await?;
        }
        branch.refresh(&operator).await?;
        let stack = branch.stack().perform(&operator).await?;
        let mut replica = Replica {
            operator: operator.clone(),
            branch,
            stack,
            analyzer: Analyzer::new()?.with_policies(dialog_html::policies()),
        };
        replica.write(STATUS).await?;
        replicas.push(replica);
    }
    let (Some(mut there), Some(mut here)) = (replicas.pop(), replicas.pop()) else {
        bail!("two replicas");
    };
    here.write(r#"(assert (t:1 :todo/status "todo" :in memory:a))"#)
        .await?;
    there
        .write(r#"(assert (t:1 :todo/status "done" :in memory:b))"#)
        .await?;
    here.pull(&there).await?;
    there.pull(&here).await?;
    let on_here = here.rows(ELECTED).await?;
    let on_there = there.rows(ELECTED).await?;
    assert_eq!(on_here.len(), 1, "one value a subject: {on_here:?}");
    assert_eq!(on_here, on_there, "one winner on both replicas");
    Ok(())
}

/// A rule writes several values of one subject under a starred name. A read of
/// the name with no star takes one of them, the same on every replica that
/// holds the commit.
#[dialog_common::test]
async fn several_values_a_rule_writes_are_read_as_one_on_every_replica() -> Result<()> {
    let text = r#"
(concept :board/score :the app.board/score :as integer)
(concept :board/best :the app.board/best :as integer)
(concept :board/pick :the app.board/pick :as {:board entity})
(induce {:when   #{(_ :board/pick! {:board ?b}) (?b :board/score* ?x)}
         :assert #{(?b :board/best* ?x)}})
(assert (b:1 :board/score* 1))
(assert (b:1 :board/score* 3))"#;
    let mut replicas = Replica::open_many(&["here", "there"], text).await?;
    let (Some(mut there), Some(mut here)) = (replicas.pop(), replicas.pop()) else {
        bail!("two replicas");
    };
    // Each replica picks on its own, unsynced: of the two values, written at
    // one version, the greater value hash is the same on both.
    here.write("(:board/pick! {:board b:1})").await?;
    there.write("(:board/pick! {:board b:1})").await?;
    let landed = ["(b:1 :board/best 3)"];
    assert_eq!(here.rows("(select (b:1 :board/best ?x))").await?, landed);
    assert_eq!(there.rows("(select (b:1 :board/best ?x))").await?, landed);
    there.pull(&here).await?;
    assert_eq!(there.rows("(select (b:1 :board/best ?x))").await?, landed);
    Ok(())
}

/// Whether `error`, or an error it was caused by, is a recursion's failure
/// to end as it ran.
fn diverged(error: &anyhow::Error) -> bool {
    use dialog_notation::live::LiveError;
    use dialog_query::error::EvaluationError;
    error.chain().any(|cause| {
        matches!(
            cause.downcast_ref::<LiveError>(),
            Some(LiveError::Evaluation(
                EvaluationError::FixpointDivergence { .. }
            ))
        ) || matches!(
            cause.downcast_ref::<EvaluationError>(),
            Some(EvaluationError::FixpointDivergence { .. })
        )
    })
}

/// A select of facts or of a concept kept current, and the rows it holds.
struct Kept {
    select: String,
    standing: dialog_notation::live::Standing,
    held: Vec<String>,
}

impl Kept {
    /// `select` kept on `replica`, polled once.
    async fn open(replica: &Replica, select: &str) -> Result<Self> {
        let query = check(&replica.analyzer, select)
            .steps()
            .iter()
            .find_map(|step| match step {
                Step::Query(query) => Some((**query).clone()),
                _ => None,
            })
            .with_context(|| format!("{select} is kept"))?;
        let mut kept = Kept {
            select: select.to_string(),
            standing: Live::over(replica.stack.clone()).standing(query)?,
            held: Vec::new(),
        };
        kept.poll(replica).await?;
        Ok(kept)
    }

    /// The rows held after a poll, sorted: a poll that moved nothing
    /// answers as the one before it.
    async fn poll(&mut self, replica: &Replica) -> Result<&[String]> {
        if let Some(rows) = self.standing.poll(&replica.operator).await? {
            self.held = rows.iter().map(ToString::to_string).collect();
            self.held.sort();
        }
        Ok(&self.held)
    }
}

/// A rule set aside because it closes a cycle through an election is named as
/// left out by a live query, and is no longer named once it is retracted, as
/// a query asked anew says at each step (#1342).
#[dialog_common::test]
async fn a_live_query_stops_naming_a_rule_left_out_once_it_is_retracted() -> Result<()> {
    let mut replica = Replica::open(
        "(concept :c/next :the xyz.c/next :as entity) (concept :c/mark :the xyz.c/mark :as text)
         (concept :c/many :the xyz.c/many :as natural)
         (concept :app/top :the xyz.app/top :as {:mark text :best natural})
         (assert (c:1 :c/next c:2)) (assert (c:2 :c/next c:3))
         (assert (c:3 :c/mark \"m\")) (assert (c:3 :c/many* 3))",
    )
    .await?;
    replica
        .write("(rule (deduce (?x :app/top {:mark ?m :best (max ?v)})) (?x :c/mark ?m) (?x :c/many* ?v))")
        .await?;
    replica
        .receive(
            "(rule (deduce (?x :c/mark ?m)) (?x :c/next ?y) (?y :app/top {:mark ?m :best ?b}))",
        )
        .await?;
    let mut kept = Kept::open(&replica, "(select (?x :c/mark ?m))").await?;
    let (rows, warned) = replica.warned(&kept.select).await?;
    assert_eq!(rows, ["(c:3 :c/mark \"m\")"]);
    assert_eq!(kept.held, rows);
    assert_eq!(warned.len(), 1, "{warned:?}");
    let rule = match kept.standing.left_out().as_slice() {
        [LeftOut::Rule { rule, .. }] => rule.clone(),
        other => bail!("the rule is left out: {other:?}"),
    };

    replica.write(&format!("(uninstall {rule})")).await?;
    kept.poll(&replica).await?;
    let (rows, warned) = replica.warned(&kept.select).await?;
    assert_eq!(rows, ["(c:3 :c/mark \"m\")"]);
    assert_eq!(kept.held, rows);
    assert_eq!(warned, Vec::<String>::new());
    let left = kept.standing.left_out();
    assert!(left.is_empty(), "{left:?}");
    Ok(())
}

/// A value two members bind stands as the newer of the two facts, whichever
/// member that is and however they are written, so where one value is
/// elected it wins over a value deduced between them. Here `1` stands on a
/// `w` and a `v` of the primary, one written before and one after the other
/// layer's `2`. Each is read as stored, through a rule, or as the one value a
/// rule derives. The other layer deduces `1` too, and it is answered once.
#[dialog_common::test]
async fn a_value_two_members_bind_stands_as_the_newer_fact() -> Result<()> {
    const PROGRAM: &str = "(concept :n/w :the app.n/w :as integer)
(concept :n/v :the app.n/v :as integer)
(concept :n/z :the app.n/z :as integer)
(concept :o/w :the app.o/w :as integer)
(concept :o/v :the app.o/v :as integer)
(concept :m/w :the demo.m/w :as integer)
(concept :m/v :the demo.m/v :as integer)
(concept :k/w :the demo.k/w :as integer)
(concept :k/v :the demo.k/v :as integer)
(concept :h/r :the demo.h/r :as integer)
(concept :h/d :the demo.h/d :as integer)
(rule (deduce (?t :m/w* ?x)) (?t :n/w* ?x))
(rule (deduce (?t :m/v* ?x)) (?t :n/v* ?x))
(rule (deduce (?t :k/w ?x)) (?t :o/w ?x))
(rule (deduce (?t :k/v ?x)) (?t :o/v ?x))
(rule (deduce (?t :h/r* ?x)) (?t :n/z* ?x :in _))
(rule (deduce (?t :h/d* ?x)) (?t :h/r* ?x :in _))";
    let mut wrong = Vec::new();
    for (w, v) in [
        (":n/w*", ":n/v*"),
        (":m/w*", ":m/v*"),
        (":k/w", ":k/v"),
        (":n/w*", ":m/v*"),
        (":k/w", ":n/v*"),
    ] {
        for body in [
            format!("(?t {w} ?x :in _) (?t {v} ?x :in _)"),
            format!("(?t {v} ?x :in _) (?t {w} ?x :in _)"),
        ] {
            for (early, late) in [("w", "v"), ("v", "w")] {
                let mut replica =
                    Replica::open(&format!("{PROGRAM}\n(rule (deduce (?t :h/r* ?x)) {body})"))
                        .await?;
                let fact =
                    |name: &str| format!("(assert (n:1 :n/{name}* 1)) (assert (n:1 :o/{name} 1))");
                replica.write(&fact(early)).await?;
                // The layer's edition is past the first write and not the last.
                for at in 0..4 {
                    replica
                        .write(&format!("(assert (n:9 :n/z* {at} :in memory:b))"))
                        .await?;
                }
                replica
                    .write(
                        "(assert (n:1 :n/z* 1 :in memory:b)) (assert (n:1 :n/z* 2 :in memory:b))",
                    )
                    .await?;
                for at in 0..12 {
                    replica.write(&format!("(assert (n:8 :n/w* {at}))")).await?;
                }
                replica.write(&fact(late)).await?;
                let rows = replica.rows("(select (n:1 :h/d* ?x))").await?;
                let both = ["(n:1 :h/d* 1)", "(n:1 :h/d* 2)"];
                let one = electing(asked(&replica, "(select (n:1 :h/r* ?x))")?)?;
                let mut elected = replica.stack.subscription(one);
                elected.poll(&replica.operator).await?;
                let elected: Vec<String> = elected
                    .results()
                    .iter()
                    .map(|row| format!("{:?}", row.view("r")))
                    .collect();
                if rows != both || elected.len() != 1 || !elected[0].contains('1') {
                    wrong.push(format!(
                        "{body}, {late} written last: {rows:?}, {elected:?}"
                    ));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// The query `select` asks.
fn asked(replica: &Replica, select: &str) -> Result<ConceptQuery> {
    check(&replica.analyzer, select)
        .steps()
        .iter()
        .find_map(|step| match step {
            Step::Query(query) => Some(query.select.clone()),
            _ => None,
        })
        .context("a query")
}

/// `query` with its relation read as one value a subject. Notation refuses
/// that beside a claim of many, and Rust can ask it.
fn electing(mut query: ConceptQuery) -> Result<ConceptQuery> {
    let mut shape = serde_json::to_value(&query.predicate)?;
    for field in shape["with"]
        .as_object_mut()
        .context("fields")?
        .values_mut()
    {
        field["cardinality"] = "one".into();
    }
    query.predicate = serde_json::from_value(shape)?;
    Ok(query)
}

/// A kept recursion is carried on from what changed, though one of its rows
/// is deduced from two sets of layers: what a poll reads does not grow with
/// the recursion. In a program that reads every layer, a row witnessed in
/// two; in one naming no layer, a chain a session's one edge opens a second
/// path through. The change is a leaf of the chain, or a row beside it. So is
/// one value elected of the recursion.
#[dialog_common::test]
async fn a_recursion_over_several_layers_is_kept_from_what_changed() -> Result<()> {
    const CLAIMS: &str = "(concept :n/w :the app.n/w :as text)
(concept :n/z :the app.n/z :as integer)
(concept :n/next :the app.n/next :as entity)
(concept :h/r :the demo.h/r :as text)";
    const EVERY: &str = "(rule (deduce (?t :h/r* ?x)) (?t :n/w* ?x :in _) (?t :n/z* _ :in _))
(rule (deduce (?t :h/r* ?x)) (?t :n/next* ?u :in _) (?u :h/r* ?x :in _))";
    const PLAIN: &str = "(rule (deduce (?t :h/r* ?x)) (?t :n/w* ?x))
(rule (deduce (?t :h/r* ?x)) (?t :n/next* ?u) (?u :h/r* ?x))";
    const SELECT: &str = "(select (?t :h/r* ?x))";
    for (rules, beside) in [
        (EVERY, "(assert (n:0 :n/z* 2 :in :session))"),
        (PLAIN, "(assert (n:20 :n/next* n:0 :in :session))"),
    ] {
        let mut reads = Vec::new();
        for size in [40, 160] {
            let mut replica = Replica::open(&format!("{CLAIMS}\n{rules}")).await?;
            let mut text = format!("(assert (n:0 :n/w* \"v\")) (assert (n:0 :n/z* 1)) {beside}");
            for at in 1..size {
                text += &format!("(assert (n:{at} :n/next* n:{}))", at - 1);
            }
            replica.write(&text).await?;
            let mut kept = Kept::open(&replica, SELECT).await?;
            let query = asked(&replica, SELECT)?;
            let mut counted = Vec::new();
            for query in [query.clone(), electing(query)?] {
                let mut subscription = replica.stack.subscription(query).counting();
                subscription.poll(&replica.operator).await?;
                counted.push(subscription);
            }
            let mut read = Vec::new();
            for write in [
                "(assert (n:9000 :n/next* n:0))",
                "(retract (n:9000 :n/next* n:0))",
                "(assert (n:9001 :n/w* \"u\")) (assert (n:9001 :n/z* 1))",
                "(retract (n:9001 :n/w* \"u\"))",
            ] {
                replica.write(write).await?;
                for counted in &mut counted {
                    let before = counted.rows_read().context("it counts")?;
                    let moved = counted.poll(&replica.operator).await?;
                    assert!(moved.is_some(), "{size}: {write} moves a row");
                    read.push(counted.rows_read().context("it counts")? - before);
                }
                kept.poll(&replica).await?;
                assert_eq!(kept.held, replica.rows(SELECT).await?, "{size}: {write}");
            }
            reads.push(read);
        }
        // A retraction finds the row it takes in the table, and reads what
        // else could derive it, which here is nothing.
        for read in &reads {
            assert!(
                read[0] > 0 && read.iter().all(|read| *read <= 8),
                "{rules}: {reads:?}"
            );
        }
    }
    Ok(())
}

/// What a kept recursion's table can hold beyond a fresh one's shows in no
/// answer: a fact asserted again in a second layer leaves the place of its
/// older copy, and a session's fact stands past every commit, those after it
/// too. Every read is asked after
/// every write, kept and afresh: of the recursion, of the one value elected
/// of it by standing, of the layer a definition over it is placed in, and of
/// what each leaves out.
#[dialog_common::test]
async fn a_kept_recursion_answers_as_a_fresh_one_whatever_its_table_holds() -> Result<()> {
    const PROGRAM: &str = "(concept :n/w :the app.n/w :as text)
(concept :n/v :the app.n/v :as text)
(concept :n/next :the app.n/next :as entity)
(concept :h/r :the demo.h/r :as text)
(concept :h/d :the demo.h/d :as text)
(rule (deduce (?t :h/r* ?x)) (?t :n/w* ?x :in _))
(rule (deduce (?t :h/r* ?x)) (?t :n/v* ?x :in _))
(rule (deduce (?t :h/r* ?x)) (?t :n/next* ?u :in _) (?u :h/r* ?x :in _))
(rule (deduce (?t :h/d* ?x)) (?t :h/r* ?x :in _))
(concept :c/d :the demo.c/d :as {:l any :x text})
(rule (deduce (?t :c/d* {:x ?x :l ?l})) (?t :h/d* ?x :in ?l))";
    const SELECTS: [&str; 4] = [
        "(select (?t :h/r* ?x))",
        "(select (?t :h/r* ?x :in ?l))",
        "(select (?t :h/d* ?x :in ?l))",
        "(select (?t :c/d* {:x ?x :l ?l}))",
    ];
    let mut replica = Replica::open(PROGRAM).await?;
    replica
        .write("(assert (n:2 :n/next* n:1)) (assert (n:3 :n/next* n:2))")
        .await?;
    let mut kept = Vec::new();
    for select in SELECTS {
        kept.push(Kept::open(&replica, select).await?);
    }
    let one = electing(asked(&replica, SELECTS[0])?)?;
    let said = |rows: &[ConceptConclusion]| {
        let mut said: Vec<String> = rows
            .iter()
            .map(|row| format!("{} {:?}", row.entity(), row.view("r")))
            .collect();
        said.sort();
        said
    };
    let mut elected = replica.stack.subscription(one.clone());
    elected.poll(&replica.operator).await?;
    let mut wrong = Vec::new();
    for write in [
        // A session's fact, then newer commits of another value beside it,
        // of the entity and of what it reaches.
        "(assert (n:1 :n/w* \"v1\" :in :session))",
        "(assert (n:1 :n/v* \"v2\"))",
        "(assert (n:9 :n/w* \"v1\"))",
        "(assert (n:9 :n/w* \"v2\"))",
        "(assert (n:2 :n/v* \"v3\"))",
        "(assert (n:9 :n/w* \"v3\"))",
        "(assert (n:1 :n/v* \"v4\" :in :session))",
        "(assert (n:3 :n/w* \"v5\"))",
        "(retract (n:1 :n/v* \"v4\" :in :session))",
        // One fact in a second layer, a third, and out of them again.
        "(assert (n:4 :n/w* \"v1\" :in memory:b))",
        "(assert (n:4 :n/w* \"v2\"))",
        "(assert (n:4 :n/w* \"v1\"))",
        "(assert (n:4 :n/w* \"v1\" :in :session))",
        "(assert (n:5 :n/next* n:4 :in memory:b))",
        "(retract (n:4 :n/w* \"v1\"))",
        "(retract (n:4 :n/w* \"v1\" :in :session))",
        "(retract (n:1 :n/w* \"v1\" :in :session))",
    ] {
        replica.write(write).await?;
        elected.poll(&replica.operator).await?;
        let mut fresh = replica.stack.subscription(one.clone());
        fresh.poll(&replica.operator).await?;
        if said(elected.results()) != said(fresh.results()) {
            wrong.push(format!(
                "{write}: elected of the kept {:?}, of a fresh one {:?}",
                said(elected.results()),
                said(fresh.results())
            ));
        }
        for kept in &mut kept {
            kept.poll(&replica).await?;
            let (rows, warned) = replica.warned(&kept.select).await?;
            let left = kept.standing.left_out();
            if kept.held != rows || left.len() != warned.len() {
                wrong.push(format!(
                    "{write}: {}: kept {:?} without {left:?}, fresh {rows:?} without {warned:?}",
                    kept.select, kept.held
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// A deduction from two layers that have no order is answered, and nothing
/// is left out, asked anew and live: a live query went on naming it as left
/// out after it was answered (#1342).
#[dialog_common::test]
async fn it_leaves_out_no_deduction_of_two_layers_without_an_order() -> Result<()> {
    let mut replica = Replica::open(
        "(concept :n/w :the app.n/w :as text) (concept :n/v :the app.n/v :as text)
         (concept :h/r :the demo.h/r :as text)
         (rule (deduce (?t :h/r* ?x)) (?t :n/v* ?x :in _) (?t :n/w* ?x :in _))",
    )
    .await?;
    let mut kept = Kept::open(&replica, "(select (?t :h/r* ?x :in ?l))").await?;
    for write in [
        "(assert (n:1 :n/v* \"x\" :in memory:a)) (assert (n:1 :n/w* \"x\" :in memory:b))",
        "(assert (n:1 :n/v* \"x\")) (assert (n:1 :n/w* \"x\"))",
    ] {
        replica.write(write).await?;
        kept.poll(&replica).await?;
        let (rows, warned) = replica.warned(&kept.select).await?;
        assert_eq!(rows, ["(n:1 :h/r* \"x\")"], "{write}");
        assert_eq!(kept.held, rows, "live: {write}");
        assert_eq!(warned, Vec::<String>::new(), "{write}");
        assert!(
            kept.standing.left_out().is_empty(),
            "live: {write}: {:?}",
            kept.standing.left_out()
        );
    }
    Ok(())
}

/// A member of every layer, `:in _`, beside one reading what a cycle of
/// rules derives from every layer: `n:1` is named in one layer and has its
/// edge in another, and `:n/far*` answers what it reaches, asked once and
/// kept current from before either fact was written. So the `unless` of
/// `:n/alone*` finds it, and that answers nothing. A member said so under
/// `unless` leaves the definition as it is where it holds nothing, and the
/// recursive member said so itself is no different.
#[dialog_common::test]
async fn a_member_of_every_layer_beside_a_recursive_one_answers_from_every_layer() -> Result<()> {
    const REACH: &str = r#"(concept :n/name :the app.n/name :as text)
(concept :n/gone :the app.n/gone :as text)
(concept :n/next :the app.n/next :as entity)
(concept :n/reach :the demo.n/reach :as entity)
(concept :n/far :the demo.n/far :as entity)
(concept :n/kept :the demo.n/kept :as entity)
(concept :n/all :the demo.n/all :as entity)
(concept :n/alone :the demo.n/alone :as text)
(rule (deduce (?a :n/reach* ?b)) (?a :n/next* ?b :in _))
(rule (deduce (?a :n/reach* ?c)) (?a :n/next* ?b :in _) (?b :n/reach* ?c))
(rule (deduce (?a :n/far* ?c)) (?a :n/name _ :in _) (?a :n/reach* ?c))
(rule (deduce (?a :n/kept* ?c)) (?a :n/reach* ?c) (unless (?a :n/gone "yes" :in _)))
(rule (deduce (?a :n/all* ?c)) (?a :n/reach* ?c :in _))
(rule (deduce (?a :n/alone* ?x)) (?a :n/name ?x :in _) (unless (?a :n/far* _)))"#;
    let layers = [":memory", ":session", "memory:a"];
    for (named, edged) in layers
        .iter()
        .flat_map(|named| layers.iter().map(move |edged| (*named, *edged)))
    {
        let mut replica = Replica::open(&elects("", REACH)).await?;
        let mut kept = Vec::new();
        for read in ["", ":in :memory", ":in _"] {
            for relation in ["far*", "kept*", "all*", "alone*"] {
                let select = format!("(select (?a :n/{relation} ?c {read}))");
                kept.push((relation, Kept::open(&replica, &select).await?));
            }
        }
        for write in [
            format!(r#"(assert (n:1 :n/name "one" :in {named}))"#),
            format!("(assert (n:1 :n/next* n:2 :in {edged}))"),
        ] {
            replica.write(&write).await?;
        }
        for (relation, kept) in &mut kept {
            let expected = match *relation {
                "alone*" => Vec::new(),
                relation => vec![format!("(n:1 :n/{relation} n:2)")],
            };
            let said = format!("{}, named {named}, edge {edged}", kept.select);
            let (rows, warned) = replica.warned(&kept.select).await?;
            assert_eq!(rows, expected, "{said}");
            assert_eq!(warned, Vec::<String>::new(), "{said}");
            assert_eq!(kept.poll(&replica).await?, expected, "{said}, kept");
        }
    }
    Ok(())
}

/// A concept whose members read every layer and whose head folds by `count`
/// or `distinct` folds across every layer, read by another's member at one
/// remove and at two, asked once and kept current.
#[dialog_common::test]
async fn a_heads_fold_of_members_of_every_layer_folds_across_them() -> Result<()> {
    for (fold, across) in [
        ("count", ["1", "2"]),
        ("distinct", [r##"#{"a"}"##, r##"#{"b" "c"}"##]),
    ] {
        let mut replica = Replica::open(&elects(
            "",
            &format!(
                r#"(concept :p/name :the app.p/name :as text)
(concept :p/tag :the app.p/tag :as text)
(concept :h/f :the demo.h/f :as {{:n any :x text}})
(rule (deduce (?t :h/f {{:x ?x :n ({fold} ?n)}})) (?t :p/name ?x :in _) (?t :p/tag* ?n :in _))
(concept :h/across :the demo.h/across :as {{:n any :x any}})
(rule (deduce (?t :h/across {{:x ?x :n ?n}})) (?t :h/f {{:x ?x :n ?n}} :in _))
(concept :h/twice :the demo.h/twice :as {{:n any :x any}})
(rule (deduce (?t :h/twice {{:x ?x :n ?n}})) (?t :h/across {{:x ?x :n ?n}}))"#
            ),
        ))
        .await?;
        let row = |concept: &str, of: &str, name: &str, folded: &str| {
            format!(r#"({of} :h/{concept} {{:n {folded} :x "{name}"}})"#)
        };
        let mut watched = Vec::new();
        for read in ["", ":in :memory", ":in _"] {
            let select = format!("(select (t:2 :h/twice {{:x ?x :n ?n}} {read}))");
            watched.push((read, replica.standing(&select)?));
        }
        for (_, watched) in &mut watched {
            watched.poll(&replica.operator).await?;
        }
        replica
            .write(
                r#"(assert (t:1 :p/name "s" :in :session)) (assert (t:1 :p/tag* "a" :in :session))
(assert (t:2 :p/name "m")) (assert (t:2 :p/tag* "b")) (assert (t:2 :p/tag* "c" :in memory:a))"#,
            )
            .await?;
        for (read, watched) in &mut watched {
            for concept in ["across", "twice"] {
                let select = format!("(select (?t :h/{concept} {{:x ?x :n ?n}} {read}))");
                assert_eq!(
                    replica.rows(&select).await?,
                    [
                        row(concept, "t:1", "s", across[0]),
                        row(concept, "t:2", "m", across[1])
                    ],
                    "{fold}: {select}"
                );
            }
            let rows = watched.poll(&replica.operator).await?;
            let rows: Vec<String> = rows.iter().flatten().map(ToString::to_string).collect();
            assert_eq!(
                rows,
                [row("twice", "t:2", "m", across[1])],
                "{fold}: kept, read {read}"
            );
        }
    }
    Ok(())
}

/// A concept whose head folds by `min` or `max` and whose every member
/// reads every layer, or one it names: one row a subject. A value the fold
/// does not keep is no answer. Kept current as each value is written, in
/// either order, and as the winner is taken back.
#[dialog_common::test]
async fn a_heads_least_or_greatest_of_every_layer_is_one_row() -> Result<()> {
    let ask = "(select (?t :h/f {:x ?x :n ?n}))";
    let row = |n: i32| format!(r#"(n:1 :h/f {{:n {n} :x "a"}})"#);
    for (fold, winner, loser) in [("min", 1, 3), ("max", 3, 1)] {
        let program = format!(
            r#"(concept :n/name :the app.n/name :as text)
(concept :n/v :the app.n/v :as integer)
(concept :h/f :the demo.h/f :as {{:n any :x any}})
(rule (deduce (?t :h/f {{:x ?x :n ({fold} ?n)}})) (?t :n/name ?x :in _) (?t :n/v* ?n :in _))"#
        );
        let named = program.replace("?x :in _", "?x :in :memory");
        for (program, won, lost) in [
            (&program, ":session", ":memory"),
            (&program, ":memory", ":session"),
            (&named, ":session", ":memory"),
            (&named, ":memory", ":session"),
        ] {
            let winning = format!("(n:1 :n/v* {winner} :in {won})");
            let losing = format!("(n:1 :n/v* {loser} :in {lost})");
            for writes in [[&winning, &losing], [&losing, &winning]] {
                let mut replica = Replica::open(program).await?;
                let mut kept = Kept::open(&replica, ask).await?;
                replica.write(r#"(assert (n:1 :n/name "a"))"#).await?;
                for write in writes {
                    replica.write(&format!("(assert {write})")).await?;
                    kept.poll(&replica).await?;
                }
                let said = format!("{fold}, {winning} and {losing}, first {}", writes[0]);
                assert_eq!(
                    replica.warned(ask).await?,
                    (vec![row(winner)], vec![]),
                    "{said}"
                );
                assert_eq!(kept.poll(&replica).await?, [row(winner)], "{said}, kept");
                replica.write(&format!("(retract {winning})")).await?;
                assert_eq!(replica.rows(ask).await?, [row(loser)], "{said}, taken back");
                assert_eq!(
                    kept.poll(&replica).await?,
                    [row(loser)],
                    "{said}, taken back"
                );
            }
        }
    }
    Ok(())
}

/// A relation of one value that two rules derive answers one and the same
/// value a subject in every read, where every premise reads every layer.
/// One commit writes both values, so they stand level, and one rule cites
/// a second fact of that commit, in this layer or another durable one: the
/// tie is broken by the rules, and not by the values: the two are stored
/// in one commit, so the one whose entity sorts later gives every subject
/// its value (#2149). A fact of
/// the session stands newer than any commit, so the rule that cites one
/// there is the newer and wins. The order of the rules and the names of
/// their variables change nothing, asked once and kept current.
#[dialog_common::test]
async fn a_tie_between_two_rules_is_broken_alike_in_every_read() -> Result<()> {
    const CLAIMS: &str = r#"(concept :n/name :the app.n/name :as text)
(concept :n/alt :the app.n/alt :as text)
(concept :n/v :the app.n/v :as integer)
(concept :h/o :the demo.h/o :as text)"#;
    let rules = |name: &str| {
        [
            format!(
                "(rule (deduce (?a :h/o ?{name})) (?a :n/name ?{name} :in _) (?a :n/v _ :in _))"
            ),
            "(rule (deduce (?a :h/o ?x)) (?a :n/alt ?x :in _))".to_string(),
        ]
    };
    let mut answers: Vec<Vec<String>> = Vec::new();
    let mut beside_session: Vec<Vec<String>> = Vec::new();
    for name in ["x", "zz", "a1"] {
        for swapped in [false, true] {
            for layer in [":memory", ":session", "memory:a"] {
                let mut rules = rules(name);
                if swapped {
                    rules.reverse();
                }
                let mut replica =
                    Replica::open(&elects("", &format!("{CLAIMS}\n{}", rules.join("\n")))).await?;
                let mut kept = Vec::new();
                for read in ["", ":in :memory", ":in _"] {
                    let select = format!("(select (?a :h/o ?x {read}))");
                    kept.push(Kept::open(&replica, &select).await?);
                }
                let written: Vec<String> = (1..=8)
                    .map(|n| {
                        format!(
                            r#"(assert (n:{n} :n/name "N{n}")) (assert (n:{n} :n/alt "A{n}"))
(assert (n:{n} :n/v {n} :in {layer}))"#
                        )
                    })
                    .collect();
                replica.write(&written.join("\n")).await?;
                for kept in &mut kept {
                    let said = format!("{}, ?{name}, {swapped}, {layer}", kept.select);
                    let rows = replica.rows(&kept.select).await?;
                    assert_eq!(kept.poll(&replica).await?, rows, "{said}, kept");
                    assert_eq!(rows.len(), 8, "{said}");
                    match layer {
                        ":session" => beside_session.push(rows),
                        _ => answers.push(rows),
                    }
                }
            }
        }
    }
    answers.dedup();
    assert_eq!(answers.len(), 1, "one answer in every read: {answers:?}");
    let of = |letter: char| answers[0].iter().filter(|row| row.contains(letter)).count();
    assert!(
        (of('N'), of('A')) == (8, 0) || (of('N'), of('A')) == (0, 8),
        "one rule wins every tie: {answers:?}"
    );
    beside_session.dedup();
    assert_eq!(beside_session.len(), 1, "{beside_session:?}");
    let newer = |row: &String| row.contains('N');
    assert!(beside_session[0].iter().all(newer), "{beside_session:?}");
    Ok(())
}

/// A relation of one value two rules derive, each reading every layer or
/// one it names: one value a subject, the newest, whichever layers it was
/// derived from.
#[dialog_common::test]
async fn a_relation_of_one_value_two_rules_derive_is_one_row() -> Result<()> {
    for memory in ["_", ":memory"] {
        let mut replica = Replica::open(&elects(
            "",
            &format!(
                r#"(concept :n/name :the app.n/name :as text)
(concept :n/alt :the app.n/alt :as text)
(concept :n/flag :the app.n/flag :as text)
(concept :h/o :the demo.h/o :as text)
(rule (deduce (?a :h/o ?x)) (?a :n/name ?x :in {memory}))
(rule (deduce (?a :h/o ?x)) (?a :n/alt ?x :in _) (?a :n/flag _ :in _))"#
            ),
        ))
        .await?;
        let ask = "(select (?a :h/o ?x))";
        let mut kept = Kept::open(&replica, ask).await?;
        for (write, expected) in [
            (r#"(n:1 :n/name "old")"#, vec![r#"(n:1 :h/o "old")"#]),
            (r#"(n:1 :n/flag "yes")"#, vec![r#"(n:1 :h/o "old")"#]),
            (
                r#"(n:1 :n/alt "new" :in :session)"#,
                vec![r#"(n:1 :h/o "new")"#],
            ),
            (
                r#"(n:1 :n/flag "yes" :in memory:a)"#,
                vec![r#"(n:1 :h/o "new")"#],
            ),
        ] {
            if write.contains("memory:a") {
                replica.write(r#"(retract (n:1 :n/flag "yes"))"#).await?;
            }
            replica.write(&format!("(assert {write})")).await?;
            let rows = replica.rows(ask).await?;
            assert_eq!(rows, expected, "{memory}: {write}");
            assert_eq!(
                kept.poll(&replica).await?,
                expected,
                "{memory}: {write}, kept"
            );
        }
        for read in [":in :memory", ":in _"] {
            let select = format!("(select (?a :h/o ?x {read}))");
            assert_eq!(
                replica.rows(&select).await?,
                [r#"(n:1 :h/o "new")"#],
                "{select}"
            );
        }
    }
    Ok(())
}

/// A definition whose one member reads a relation or a concept answers as
/// what it reads does, at one remove and at two, whichever layers the facts
/// lie in, asked once and kept current, whatever the rules name their
/// variables, and a head folding by `max` or `min` is no different.
#[dialog_common::test]
async fn a_definition_of_one_member_answers_as_what_it_reads_does() -> Result<()> {
    let layers = [":memory", ":session", "memory:a"];
    let placed = layers
        .iter()
        .flat_map(|one| layers.iter().map(move |two| (*one, *two)));
    for (one, two) in placed {
        for (value, other) in [("n", "m"), ("m", "n")] {
            let mut replica = Replica::open(&elects(
                "",
                &format!(
                    r#"(concept :n/w :the app.n/w :as integer)
(concept :n/v :the app.n/v :as integer)
(concept :n/z :the app.n/z :as integer)
(concept :h/a :the demo.h/a :as integer)
(concept :h/b :the demo.h/b :as integer)
(concept :h/c :the demo.h/c :as integer)
(concept :h/d :the demo.h/d :as integer)
(concept :h/e :the demo.h/e :as integer)
(rule (deduce (?t :h/a ?{value})) (?t :n/w ?{value} :in _) (?t :n/z* _ :in _))
(rule (deduce (?t :h/b ?{other})) (?t :h/a ?{other} :in _))
(rule (deduce (?t :h/c ?{value})) (?t :h/b ?{value} :in _))
(rule (deduce (?t :h/d ?{value})) (?t :n/v ?{value} :in _) (?t :h/b ?{other} :in _))
(rule (deduce (?t :h/e ?{other})) (?t :h/d ?{other} :in _))
(concept :k/a :the demo.k/a :as {{:n any}})
(rule (deduce (?t :k/a {{:n (max ?n)}})) (?t :n/w* ?n :in _) (?t :n/z* _ :in _))
(concept :k/b :the demo.k/b :as {{:n any}})
(rule (deduce (?t :k/b {{:n ?n}})) (?t :k/a {{:n ?n}} :in _))
(concept :k/c :the demo.k/c :as {{:n any}})
(rule (deduce (?t :k/c {{:n ?n}})) (?t :k/b {{:n ?n}} :in _))
(concept :k/d :the demo.k/d :as {{:n any}})
(rule (deduce (?t :k/d {{:n (min ?n)}})) (?t :h/b* ?n :in _))
(concept :k/e :the demo.k/e :as {{:n any}})
(rule (deduce (?t :k/e {{:n ?n}})) (?t :k/d {{:n ?n}} :in _))"#
                ),
            ))
            .await?;
            let read = |name: &str| match name.starts_with('k') {
                true => format!("(select (?t :{name} {{:n ?n}}))"),
                false => format!("(select (?t :{name} ?n))"),
            };
            let mut kept = Vec::new();
            for name in [
                "h/a", "h/b", "h/c", "h/d", "h/e", "k/a", "k/b", "k/c", "k/d", "k/e",
            ] {
                kept.push((name, Kept::open(&replica, &read(name)).await?));
            }
            for write in [
                format!("(assert (n:1 :n/w 7 :in {one}))"),
                format!("(assert (n:1 :n/v 5 :in {two}))"),
                format!("(assert (n:1 :n/z* 1 :in {two}))"),
            ] {
                replica.write(&write).await?;
                for (_, kept) in &mut kept {
                    kept.poll(&replica).await?;
                }
            }
            for (name, kept) in &mut kept {
                let said = format!(":{name}, {one} and {two}, value ?{value}");
                let folded = if name.starts_with("h/d") || name.starts_with("h/e") {
                    5
                } else {
                    7
                };
                let expected = vec![match name.starts_with('k') {
                    true => format!("(n:1 :{name} {{:n {folded}}})"),
                    false => format!("(n:1 :{name} {folded})"),
                }];
                assert_eq!(replica.rows(&read(name)).await?, expected, "{said}");
                assert_eq!(kept.poll(&replica).await?, expected, "{said}, kept");
            }
        }
    }
    Ok(())
}

/// A recursion whose premises read every layer follows each hop whichever
/// layer holds it, two layers with no order between them among them.
#[dialog_common::test]
async fn a_recursion_follows_each_hop_whichever_layer_holds_it() -> Result<()> {
    let mut replica = Replica::open(
        r#"(concept :n/w :the app.n/w :as integer)
(concept :n/z :the app.n/z :as integer)
(concept :n/next :the app.n/next :as entity)
(concept :h/r :the demo.h/r :as integer)
(concept :h/d :the demo.h/d :as integer)
(rule (deduce (?t :h/r* ?x)) (?t :n/w* ?x :in _) (?t :n/z* _ :in _))
(rule (deduce (?t :h/r* ?x)) (?t :n/next* ?u :in _) (?u :h/r* ?x :in _))
(rule (deduce (?t :h/d* ?x)) (?t :h/r* ?x :in _))"#,
    )
    .await?;
    let read = "(select (?t :h/d* ?x))";
    let mut kept = Kept::open(&replica, read).await?;
    for write in [
        "(assert (n:1 :n/w* 7 :in memory:a))",
        "(assert (n:1 :n/z* 1 :in memory:b))",
        "(assert (n:2 :n/w* 5 :in memory:a))",
        "(assert (n:2 :n/z* 1))",
        "(assert (n:3 :n/next* n:2))",
        "(assert (n:4 :n/next* n:3 :in memory:b))",
        "(assert (n:5 :n/next* n:4))",
        "(assert (n:6 :n/next* n:1))",
    ] {
        replica.write(write).await?;
        kept.poll(&replica).await?;
    }
    let expected = [(1, 7), (2, 5), (3, 5), (4, 5), (5, 5), (6, 7)]
        .map(|(at, value)| format!("(n:{at} :h/d* {value})"));
    assert_eq!(replica.rows(read).await?, expected);
    assert_eq!(kept.poll(&replica).await?, expected, "kept");
    Ok(())
}

/// A value deduced in several ways from several layers is answered once,
/// whichever rule, member or fact came first.
#[dialog_common::test]
async fn a_value_deduced_in_several_ways_is_answered_once_in_any_order() -> Result<()> {
    let rules = [
        "(rule (deduce (?t :h/i* ?x)) (?t :n/u* ?x :in _) (?t :n/w* _ :in _))",
        "(rule (deduce (?t :h/i* ?x)) (?t :n/u* ?x :in _) (?t :n/z* _ :in _))",
    ];
    let writes = [
        "(assert (n:1 :n/u* 7 :in memory:a))",
        "(assert (n:1 :n/w* 1 :in memory:b))",
        "(assert (n:1 :n/z* 1 :in memory:a))",
        "(assert (n:1 :n/w* 2 :in :session))",
    ];
    for turn in [false, true] {
        for from in 0..writes.len() {
            let (one, two) = match turn {
                false => (rules[0], rules[1]),
                true => (rules[1], rules[0]),
            };
            let mut replica = Replica::open(&format!(
                r#"(concept :n/u :the app.n/u :as integer)
(concept :n/w :the app.n/w :as integer)
(concept :n/z :the app.n/z :as integer)
(concept :h/i :the demo.h/i :as integer)
(concept :h/j :the demo.h/j :as integer)
{one}
{two}
(rule (deduce (?t :h/j* ?x)) (?t :h/i* ?x :in _))"#
            ))
            .await?;
            let read = "(select (?t :h/j* ?x))";
            let mut kept = Kept::open(&replica, read).await?;
            for at in 0..writes.len() {
                replica.write(writes[(from + at) % writes.len()]).await?;
                kept.poll(&replica).await?;
            }
            let expected = vec!["(n:1 :h/j* 7)".to_string()];
            let said = format!("rules turned {turn}, writes from {from}");
            assert_eq!(replica.rows(read).await?, expected, "{said}");
            assert_eq!(kept.poll(&replica).await?, expected, "{said}, kept");
        }
    }
    Ok(())
}

/// A deduction of facts in two layers no stack orders, `memory:a` and
/// `memory:b`: with each premise naming its own layer it answers, in a
/// select and in a view, and with premises naming none it reads the
/// primary, which holds neither. What it derives is in the primary, so a
/// read of it in the one a variable names, `memory:a`, finds stored facts
/// alone.
#[dialog_common::test]
async fn a_deduction_reads_each_premise_in_the_layer_it_names() -> Result<()> {
    let mut replica = Replica::open(
        r#"(concept :todo/title :the app.todo/title :as text)
(concept :todo/rank :the app.todo/rank :as integer)
(concept :todo/card :the app.todo/card :as {:title text :rank integer})
(concept :todo/placed-card :the app.todo/placed-card :as {:title text :rank integer})
(concept :app/layer :the app.app/layer :as entity)
(concept :todo/placed-page :the app.todo/placed-page :as {:html any})
(rule (deduce (?t :todo/card {:title ?title :rank ?r})) (?t :todo/title ?title) (?t :todo/rank ?r))
(rule (deduce (?t :todo/placed-card {:title ?title :rank ?r}))
  (?t :todo/title ?title :in memory:a) (?t :todo/rank ?r :in memory:b))
(view/html (?t :todo/placed-page [:p ?title])
  (?t :todo/placed-card {:title ?title}))"#,
    )
    .await?;
    replica
        .write(
            r#"(assert (t:1 :todo/title "A" :in memory:a))
(assert (t:1 :todo/rank 1 :in memory:b))
(assert (cfg:main :app/layer memory:a))"#,
        )
        .await?;
    assert_eq!(
        replica
            .rows("(select (?t :todo/placed-card {:title ?title}))")
            .await?,
        [r#"(t:1 :todo/placed-card {:rank 1 :title "A"})"#]
    );
    let mut placed = replica.watch("(select (?t :todo/placed-page {:html ?h}))")?;
    placed.poll(&replica).await?;
    assert!(placed.value().contains("\"A\""), "{}", placed.value());
    for select in [
        "(select (?t :todo/card {:title ?title}))",
        "(select (?t :todo/card {:title ?title} :in _))",
        "(select {:l ?l} (cfg:main :app/layer ?l) (?t :todo/placed-card {:title ?title} :in ?l))",
    ] {
        assert_eq!(
            replica.rows(select).await?,
            Vec::<String>::new(),
            "{select}"
        );
    }
    replica
        .write(r#"(assert (t:1 :todo/placed-card {:title "B" :rank 2} :in memory:a))"#)
        .await?;
    assert_eq!(
        replica
            .rows("(select {:l ?l} (cfg:main :app/layer ?l) (?t :todo/placed-card {:title ?title} :in ?l))")
            .await?,
        ["{:l memory:a}"],
        "a stored card is in the layer that holds it"
    );
    Ok(())
}

/// A rule that counts without end is left out of every way its relation is
/// read, in a layer too: each answers what is written. The rule concludes in
/// the primary, so a read of another layer runs no rule and has none to warn
/// of.
#[dialog_common::test]
async fn a_rule_without_end_fails_no_read_of_its_relation_in_a_layer() -> Result<()> {
    let mut replica = Replica::open(
        r#"(concept :todo/climb :the app.todo/climb :as integer)
(concept :todo/placed :the app.todo/placed :as {:at integer})
(rule (deduce (?t :todo/climb* ?m)) (?t :todo/climb* ?n) ([?n 1] math-sum ?m))
(rule (deduce (?t :todo/placed* {:at ?n})) (?t :todo/climb* ?n))"#,
    )
    .await?;
    replica
        .write(
            r#"(assert (t:1 :todo/climb* 1 :in memory:a))
(assert (t:2 :todo/climb* 7))"#,
        )
        .await?;
    let one = "(t:1 :todo/climb* 1)";
    let two = "(t:2 :todo/climb* 7)";
    let placed = |row: &str| {
        let row = row.replace(":todo/climb* ", ":todo/placed* {:at ");
        row.replace(')', "})")
    };
    for (select, rows, warns) in [
        ("?n))", vec![two], true),
        ("?n :in memory:a))", vec![one], false),
        ("?n :in _))", vec![one, two], true),
        ("?n :in ?l))", vec![one, two], true),
    ] {
        let climb = format!("(select (?t :todo/climb* {select}");
        let concept = climb.replace(":todo/climb* ?n", ":todo/placed* {:at ?n}");
        let mut reads: Vec<(String, Vec<String>)> =
            vec![(climb, rows.iter().map(|row| row.to_string()).collect())];
        if warns {
            reads.push((concept, vec![placed(two)]));
        }
        for (select, rows) in reads {
            let (answered, said) = replica.warned(&select).await?;
            assert_eq!(answered, rows, "{select}");
            assert_eq!(said.len(), usize::from(warns), "{select}: {said:?}");
            assert!(
                said.iter().all(|said| said.contains("unsettled")),
                "{select}: {said:?}"
            );
        }
    }
    Ok(())
}

/// A view or a concept that nothing selects or subscribes to is never
/// evaluated. Observed by a tripwire: the view `:todo/page` and the
/// concept `:todo/placed*` read `:todo/climb*`, which a rule derives from
/// itself plus one and the test makes fail, and so fail whenever they run,
/// with the engine's `EvaluationError::FixpointDivergence`. Beside them, in one document, a view of
/// other markup over the same facts, `:todo/plain`, is subscribed alone.
/// Commits that would make the tripwires fail land, the subscription's
/// polls answer and fold to what a select answers, and nothing of either
/// tripwire surfaces, while selecting each of them fails as it should.
#[dialog_common::test]
async fn a_view_or_concept_nothing_subscribes_to_is_never_evaluated() -> Result<()> {
    let mut replica = Replica::open(
        r#"(concept :todo/title :the app.todo/title :as text)
(concept :todo/climb :the app.todo/climb :as integer)
(concept :todo/page :the app.todo/page :as {:html any})
(concept :todo/plain :the app.todo/plain :as {:html any})
(concept :todo/placed :the app.todo/placed :as {:at integer})
(rule (deduce (?t :todo/climb* ?m)) (?t :todo/climb* ?n) ([?n 1] math-sum ?m))
(view/html (?t :todo/page [:ul ... (distinct [:li ?n])])
  (?t :todo/title _ :in memory:a)
  (?t :todo/climb* ?n))
(rule (deduce (?t :todo/placed* {:at ?n})) (?t :todo/climb* ?n))
(view/html (?t :todo/plain [:h1 ?title]) (?t :todo/title ?title :in memory:a))"#,
    )
    .await?;
    fail_recursion(&replica.branch, "app.todo/climb");
    let mut plain = replica.watch("(select (t:1 :todo/plain ?v))")?;
    plain.poll(&replica).await?;
    assert_eq!(plain.value(), "");
    replica
        .write(
            r#"(assert (t:1 :todo/title "A" :in memory:a))
(assert (t:1 :todo/climb* 1))"#,
        )
        .await?;
    plain.poll(&replica).await?;
    assert_eq!(plain.value(), "{:html [:h1 \"A\"]}");
    replica.write(r#"(assert (t:1 :todo/climb* 5000))"#).await?;
    plain.poll(&replica).await?;
    assert_eq!(
        replica.rows("(select (t:1 :todo/plain ?v))").await?,
        [format!("(t:1 :todo/plain {})", plain.value())]
    );
    for tripwire in [
        "(select (?t :todo/page {:html ?h}))",
        "(select (?t :todo/placed* {:at ?x}))",
    ] {
        let selected = replica.rows(tripwire).await;
        assert!(
            selected.as_ref().is_err_and(diverged),
            "{tripwire} fails when it runs: {selected:?}"
        );
    }
    Ok(())
}

/// A board's scores gathered in a concept's field
/// (`design/views/differential-subscriptions.md`, §3.6): their set,
/// `(distinct ?x)`, `#{}` for a board with none, and how many there are,
/// `(count ?x)`, 0 for none; a board with no score is still an answer.
/// The select answers what a subscription's edits fold to, before and
/// after a score is added and one taken away, and each change is a `set`
/// of each field, whole: what is gathered is no row of the value.
#[dialog_common::test]
async fn it_gathers_a_set_and_a_count_of_a_field_in_a_concepts_head() -> Result<()> {
    let mut replica = Replica::open(&format!(
        "{SCORES}
(concept :board/scores :the app.board/scores :as {{:all any :n any}})
(assert (b:2 :board/name \"Away\"))
(rule (deduce (?b :board/scores {{:all (distinct ?x) :n (count ?x)}}))
  (?b :board/name _) (?b :board/score* ?x))"
    ))
    .await?;
    assert_eq!(
        replica.rows("(select (?b :board/scores ?v))").await?,
        [
            "(b:1 :board/scores {:all #{1 3} :n 2})",
            "(b:2 :board/scores {:all #{} :n 0})"
        ]
    );
    let mut watched = replica.watch("(select (b:1 :board/scores ?v))")?;
    watched.poll(&replica).await?;
    assert_eq!(watched.value(), "{:all #{1 3} :n 2}");
    let steps = [
        (
            "(assert (b:1 :board/score* 7))",
            "{:all #{1 3 7} :n 3}",
            ["(set [:all] #{1 3 7})", "(set [:n] 3)"],
        ),
        (
            "(retract (b:1 :board/score* 1))",
            "{:all #{3 7} :n 2}",
            ["(set [:all] #{3 7})", "(set [:n] 2)"],
        ),
    ];
    for (write, value, sets) in steps {
        replica.write(write).await?;
        let edits = watched.poll(&replica).await?;
        assert!(set_in_place(&edits), "{write}: {edits:?}");
        let said: Vec<String> = edits
            .iter()
            .flat_map(|edit| watched.subscription.shaped.said(edit))
            .collect();
        assert_eq!(said, sets, "{write}: one set of each field");
        assert_eq!(watched.value(), value, "{write}");
        assert_eq!(
            replica.rows("(select (b:1 :board/scores ?v))").await?,
            [format!("(b:1 :board/scores {value})")],
            "{write}: the select answers what the edits fold to"
        );
    }
    Ok(())
}

/// The boards, scores folded in premises (`track-concept.md` C22): a
/// concept, a `deduce` and a view reading `(count ?n)` and `(distinct ?s)`
/// as a read's term, and `(max ?x)` and `(min ?x)` beside them.
const FOLDED: &str = r#"
(assert (b:2 :board/name "Away"))
(concept :board/tally :the app.board/tally :as {:n any :all any})
(rule (deduce (?b :board/tally {:n ?n :all ?s}))
  (?b :board/name _) (?b :board/score* ?each) (?n = (count ?each)) (?b :board/score* ?each2) (?s = (distinct ?each2)))
(concept :board/busy :the app.board/busy :as {:n natural})
(rule (deduce (?b :board/busy {:n ?n}))
  (?b :board/name _) (?b :board/score* ?each) (?n = (count ?each)) (?n > 1))
(concept :board/many :the app.board/many :as natural)
(rule (deduce (?b :board/many ?n)) (?b :board/name _) (?b :board/score* ?each) (?n = (count ?each)))
(concept :board/set :the app.board/set :as any)
(rule (deduce (?b :board/set (distinct ?x))) (?b :board/score* _) (?b :board/score* ?x))
(concept :board/peak :the app.board/peak :as integer)
(rule (deduce (?b :board/peak ?x)) (?b :board/score* ?x-each) (?x = (max ?x-each)))
(concept :board/edge :the app.board/edge :as {:low integer})
(rule (deduce (?b :board/edge {:low ?x})) (?b :board/score* ?x-each) (?x = (min ?x-each)))
(concept :board/tally-page :the app.board/tally-page :as {:html any})
(view/html (?b :board/tally-page ?h)
  (?b :board/name ?m) (?b :board/score* ?each) (?n = (count ?each)) (?b :board/score* ?x-each) (?x = (max ?x-each))
  (?h = [:p ?m " " ?n " " ?x]))
(concept :board/count-page :the app.board/count-page :as {:html any})
(view/html (?b :board/count-page ?h)
  (?b :board/name ?m) (?b :board/score* ?each) (?n = (count ?each))
  (?h = [:p ?m " " ?n]))"#;

/// An aggregator stands after `=` as an elector does (`track-concept.md`
/// C22): `(?b :board/score* ?each) (?n = (count ?each))` binds `?n` to how
/// many scores `?b` has, and `(distinct ?each)` gives the set of their
/// distinct values, each folded by a stored rule
/// (`dialog_notation::phase::fold`). Where another premise binds the
/// board, a board with no score is a group: `0` and `#{}`, and the board
/// stays. It runs from a select, a concept (comparing the count), a
/// `deduce` and a view; two aggregators over one read stand together.
#[dialog_common::test]
async fn an_aggregator_read_in_a_premise_folds_in_a_select_a_concept_a_deduce_and_a_view()
-> Result<()> {
    let replica = Replica::open(&format!("{SCORES}\n{FOLDED}")).await?;
    let cases: [(&str, &[&str]); 9] = [
        (
            "(select {:b ?b :n ?n} (?b :board/score* _) (?b :board/score* ?each) (?n = (count ?each)))",
            &["{:b b:1 :n 2}"],
        ),
        (
            "(select {:b ?b :m ?m} (?b :board/name ?m) (?b :board/score* ?each) (?n = (count ?each)) (?n = 0))",
            &["{:b b:2 :m \"Away\"}"],
        ),
        (
            "(select {:b ?b :m ?m} (?b :board/name ?m) (?b :board/score* ?each) (?n = (count ?each)) (?n > 1))",
            &["{:b b:1 :m \"Home\"}"],
        ),
        (
            "(select (?b :board/tally ?v))",
            &[
                "(b:1 :board/tally {:all #{1 3} :n 2})",
                "(b:2 :board/tally {:all #{} :n 0})",
            ],
        ),
        (
            "(select (?b :board/busy ?v))",
            &["(b:1 :board/busy {:n 2})"],
        ),
        (
            "(select (?b :board/many ?n))",
            &["(b:1 :board/many 2)", "(b:2 :board/many 0)"],
        ),
        ("(select (?b :board/set ?s))", &["(b:1 :board/set #{1 3})"]),
        ("(select (?b :board/peak ?x))", &["(b:1 :board/peak 3)"]),
        (
            "(select (?b :board/edge ?v))",
            &["(b:1 :board/edge {:low 1})"],
        ),
    ];
    for (select, expected) in cases {
        assert_eq!(replica.rows(select).await?, expected, "{select}");
    }
    let mut page = replica.watch("(select (b:2 :board/count-page {:html ?h}))")?;
    page.poll(&replica).await?;
    assert_eq!(page.value(), "{:html [:p \"Away\" \" \" 0]}");
    let mut page = replica.watch("(select (b:1 :board/tally-page {:html ?h}))")?;
    page.poll(&replica).await?;
    assert_eq!(page.value(), "{:html [:p \"Home\" \" \" 2 \" \" 3]}");
    Ok(())
}

/// A fold read in a premise is kept current as any derived value is: a
/// view's subscription and a select kept standing move with each score
/// added and taken away, and answer what a select asked afresh answers
/// (`design/notation-integration.md` §4).
#[dialog_common::test]
async fn a_fold_read_in_a_premise_is_kept_current_under_subscription() -> Result<()> {
    let mut replica = Replica::open(&format!("{SCORES}\n{FOLDED}")).await?;
    let mut page = replica.watch("(select (b:2 :board/count-page {:html ?h}))")?;
    page.poll(&replica).await?;
    let select = "(select {:b ?b :m ?m} (?b :board/name ?m) (?b :board/score* ?each) (?n = (count ?each)) (?n > 1))";
    let query = check(&replica.analyzer, select)
        .steps()
        .iter()
        .find_map(|step| match step {
            Step::Query(query) => Some((**query).clone()),
            _ => None,
        })
        .context("a select of facts")?;
    assert_eq!(
        query.laid.len(),
        1,
        "the fold is laid over the select alone"
    );
    let mut standing = Live::over(replica.stack.clone()).standing(query)?;
    let mut answered: Vec<String> = Vec::new();
    if let Some(rows) = standing.poll(&replica.operator).await? {
        answered = rows.iter().map(ToString::to_string).collect();
    }
    let steps = [
        (
            "(assert (b:2 :board/score* 7))",
            "{:html [:p \"Away\" \" \" 1]}",
        ),
        (
            "(assert (b:2 :board/score* 9))",
            "{:html [:p \"Away\" \" \" 2]}",
        ),
        (
            "(retract (b:2 :board/score* 7))",
            "{:html [:p \"Away\" \" \" 1]}",
        ),
    ];
    for (write, value) in steps {
        replica.write(write).await?;
        page.poll(&replica).await?;
        assert_eq!(page.value(), value, "{write}");
        // A poll that moved nothing answers as the one before it.
        if let Some(rows) = standing.poll(&replica.operator).await? {
            answered = rows.iter().map(ToString::to_string).collect();
        }
        answered.sort();
        assert_eq!(
            answered,
            replica.rows(select).await?,
            "{write}: standing as asked"
        );
        assert_eq!(
            replica
                .rows("(select (b:2 :board/count-page {:html ?h}))")
                .await?,
            [format!("(b:2 :board/count-page {value})")],
            "{write}: the select answers what the edits fold to"
        );
    }
    Ok(())
}

/// What an aggregator folds is the one read it stands in. One variable
/// folded by two reads is refused at the check, `Error::Twofold`, and
/// nothing of the document is staged. A fold of a record's member is
/// accepted (C31 item 5; it runs in `premise_folds.rs`
/// `it_folds_what_a_premise_reads_whatever_binds_it_*`).
#[dialog_common::test]
async fn it_refuses_an_aggregator_over_two_reads_and_accepts_one_over_a_records_member()
-> Result<()> {
    for (text, twofold) in [
        (
            format!(
                "{SCORES}\n(select [?b ?m] (?b :board/name ?m) (?b :board/score* ?each) (?n = (count ?each)) \
                 (?b :board/name ?each2) (?n = (count ?each2)))"
            ),
            true,
        ),
        (
            format!(
                "{SCORES}\n(select {{:b ?b :n (count ?n)}} (?b :board/best _) (?b :board/best* {{:best ?n}}))"
            ),
            false,
        ),
    ] {
        let analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
        let checked = check(&analyzer, &text);
        let refused = checked
            .refusals()
            .find_map(|diagnostic| diagnostic.refusal.clone());
        match twofold {
            true => assert!(
                matches!(&refused, Some(Error::Twofold(first, second))
                    if first == "(?n = (count ?each))" && second == "(?n = (count ?each2))"),
                "{refused:?}"
            ),
            false => assert!(refused.is_none(), "{refused:?}"),
        }
        if twofold {
            assert!(checked.steps().is_empty(), "nothing staged: {text}");
        }
    }
    Ok(())
}

/// A `deduce` folding `(distinct ?x)` is a stored rule (a change to what
/// a replica stores: `Aggregator::Distinct` is read back now): it encodes
/// and decodes to itself, and a peer that pulls it, and never checked
/// the document, answers it.
#[dialog_common::test]
async fn a_stored_distinct_fold_round_trips_and_answers_on_a_peer() -> Result<()> {
    let rule = "(concept :board/set :the app.board/set :as any)
(rule (deduce (?b :board/set (distinct ?x))) (?b :board/score* _) (?b :board/score* ?x))";
    let analyzer = Analyzer::new()?;
    let checked = check(&analyzer, &format!("{SCORES}\n{rule}"));
    let deduced = checked
        .steps()
        .iter()
        .find_map(|step| match step {
            Step::Deduce(rule) => Some(rule.rule.clone()),
            _ => None,
        })
        .context("a stored rule")?;
    let decoded =
        dialog_query::DeductiveRule::restore(&deduced.stored()).map_err(anyhow::Error::msg)?;
    assert_eq!(decoded.this(), deduced.this());
    assert!(decoded.same(&deduced), "decodes to itself");
    let mut replicas = Replica::open_many(&["here", "there"], SCORES).await?;
    let (Some(mut there), Some(mut here)) = (replicas.pop(), replicas.pop()) else {
        bail!("two replicas");
    };
    here.write(rule).await?;
    there.pull(&here).await?;
    // The peer declares the relation to read it, and installs nothing.
    there
        .write("(concept :board/set :the app.board/set :as any)")
        .await?;
    assert_eq!(
        there.rows("(select (?b :board/set ?s))").await?,
        ["(b:1 :board/set #{1 3})"]
    );
    Ok(())
}

/// How the write of a `distinct` is picked changes no answer, so a definition
/// says it in one way: the rule lowered from `claim-one` and the one from
/// `claim-many` are one rule to the engine. Of a set, a fact that is stored and
/// what a second rule concludes of the same entity, a relation of one value
/// elects one and a relation of many holds each: asked once, kept standing, and
/// after a pull. The reader picks, by its own star.
#[dialog_common::test]
async fn it_elects_beside_a_distinct_however_its_write_is_picked() -> Result<()> {
    let concepts = "(concept :board/set :the app.board/set :as any)
(concept :board/sets :the app.board/sets :as any)";
    let gathers =
        "(rule (deduce (?b :board/set (distinct ?x))) (?b :board/score* _) (?b :board/score* ?x))
(rule (deduce (?b :board/sets* (distinct ?x))) (?b :board/score* _) (?b :board/score* ?x))";
    let analyzer = Analyzer::new()?;
    let checked = check(&analyzer, &format!("{SCORES}\n{concepts}\n{gathers}"));
    let mut rules = 0;
    for step in checked.steps() {
        let Step::Deduce(rule) = step else { continue };
        let Definition::Deduce(said) = rule
            .rule
            .named_definition()
            .context("it is stored")?
            .definition()
            .clone()
        else {
            bail!("a deduction");
        };
        let lowered = [Pick::One, Pick::Many].map(|pick| {
            let mut said = said.clone();
            said.assert[0].pick = pick;
            match Definition::Deduce(said).lower() {
                Ok(Lowered::Deduce(lowered)) => (lowered.this(), lowered.stored()),
                other => panic!("{pick:?}: {other:?}"),
            }
        });
        assert_eq!(lowered[0], lowered[1]);
        rules += 1;
    }
    assert_eq!(rules, 2);

    let asked = [
        ("(select (b:1 :board/set ?s))", 1),
        ("(select (b:1 :board/sets* ?s))", 3),
    ];
    let mut replicas =
        Replica::open_many(&["here", "there"], &format!("{SCORES}\n{concepts}")).await?;
    let (Some(mut there), Some(mut here)) = (replicas.pop(), replicas.pop()) else {
        bail!("two replicas");
    };
    let mut kept = Vec::new();
    for (select, _) in asked {
        kept.push(Kept::open(&here, select).await?);
    }
    let beside = [
        gathers,
        "(assert (b:1 :board/set 9)) (assert (b:1 :board/sets* 9))",
        "(rule (deduce (?b :board/set ?n)) (?b :board/name ?n))
(rule (deduce (?b :board/sets* ?n)) (?b :board/name ?n))",
    ];
    for (at, written) in beside.into_iter().enumerate() {
        here.write(written).await?;
        there.pull(&here).await?;
        for ((select, all), kept) in asked.iter().zip(&mut kept) {
            let rows = here.rows(select).await?;
            assert_eq!(rows.len(), (at + 1).min(*all), "{written}: {rows:?}");
            assert_eq!(there.rows(select).await?, rows, "{written}: after a pull");
            kept.poll(&here).await?;
            assert_eq!(kept.held, rows, "{written}: kept standing");
        }
    }
    Ok(())
}

/// A premise compares a field another concept gathers in its head, `(?n >
/// 1)` of a concept's `{:n (count ?x)}`, as it does any field: the concept
/// is stored as rules, and the premise reads what they conclude.
#[dialog_common::test]
async fn a_premise_reads_a_field_a_concept_gathers_in_its_head() -> Result<()> {
    let replica = Replica::open(&format!(
        "{SCORES}
(assert (b:2 :board/name \"Away\"))
(assert (b:2 :board/score* 7))
(concept :board/counted :the app.board/counted :as {{:n any}})
(rule (deduce (?b :board/counted {{:n (count ?x)}})) (?b :board/name _) (?b :board/score* ?x))
(concept :board/busy :the app.board/busy :as {{:n any}})
(rule (deduce (?b :board/busy {{:n ?n}})) (?b :board/counted {{:n ?n}}) (?n > 1))"
    ))
    .await?;
    assert_eq!(
        replica.rows("(select (?b :board/busy ?v))").await?,
        ["(b:1 :board/busy {:n 2})"]
    );
    assert_eq!(
        replica
            .rows("(select {:b ?b :n ?n} (?b :board/counted {:n ?n}) (?n < 2))")
            .await?,
        ["{:b b:2 :n 1}"]
    );
    Ok(())
}

/// A gathering concept is read as any concept is. A member that may be
/// missing beside a gathered field, `:motto (option ?m)`, is held where
/// the board has one and left out where it has none, never answered as
/// `(option …)`; and a read naming fewer fields than the record holds,
/// `{:all ?a}`, or the boards with a motto, `{:motto _}`, answers each board
/// it matches with its whole record, as a read of a concept with no gathered
/// field does, and as this one is read on every other device.
#[dialog_common::test]
async fn it_reads_a_gathering_concept_by_fewer_fields_and_an_absent_member() -> Result<()> {
    let replica = Replica::open(&format!(
        "{SCORES}
(concept :board/motto :the app.board/motto :as text)
(concept :board/card :the app.board/card :as {{:name text :motto (option text) :all any}})
(assert (b:2 :board/name \"Away\"))
(assert (b:1 :board/motto \"go\"))
(rule (deduce (?b :board/card {{:name ?n :motto (option ?m) :all (distinct ?x)}}))
  (?b :board/name ?n :board/motto (option ?m)) (?b :board/score* ?x))"
    ))
    .await?;
    assert_eq!(
        replica.rows("(select (?b :board/card ?v))").await?,
        [
            "(b:1 :board/card {:all #{1 3} :motto \"go\" :name \"Home\"})",
            "(b:2 :board/card {:all #{} :name \"Away\"})"
        ]
    );
    assert_eq!(
        replica.rows("(select (?b :board/card {:all ?a}))").await?,
        [
            "(b:1 :board/card {:all #{1 3} :motto \"go\" :name \"Home\"})",
            "(b:2 :board/card {:all #{} :name \"Away\"})"
        ]
    );
    assert_eq!(
        replica
            .rows("(select (?b :board/card {:name ?n :motto _}))")
            .await?,
        ["(b:1 :board/card {:all #{1 3} :motto \"go\" :name \"Home\"})"]
    );
    Ok(())
}

/// A concept reads another that gathers as it reads any concept: by the
/// fields it names, the gathered one left out (a board with no score is
/// still a board), by a field given as a constant, with a variable it
/// compares, and by the gathered field placed whole in its head; a view
/// reading it so keeps the read current. A board's rows enter and leave
/// as its name starts and stops matching. The gathered field compared
/// rather than placed, `(unless (?a = #{}))`, is refused at the check,
/// `Error::Unsupported` (a known gap, `design/notation-integration.md`
/// §6): nothing of the gathering concept is stored for a premise to
/// filter by.
#[dialog_common::test]
async fn a_concept_reads_another_that_gathers_by_its_fields() -> Result<()> {
    const READ: &str = r#"
(concept :board/card :the app.board/card :as {:name text :all any})
(concept :board/title :the app.board/title :as {:name text})
(concept :board/home :the app.board/home :as {:name text})
(concept :board/other :the app.board/other :as {:name text})
(concept :board/set :the app.board/set :as {:all any})
(concept :board/titled :the app.board/titled :as {:html any})
(rule (deduce (?b :board/card {:name ?n :all (distinct ?x)}))
  (?b :board/name ?n) (?b :board/score* ?x))"#;
    let mut replica = Replica::open(&format!(
        "{SCORES}
{READ}
(assert (b:2 :board/name \"Away\"))
(rule (deduce (?b :board/title {{:name ?n}})) (?b :board/card {{:name ?n}}))
(rule (deduce (?b :board/home {{:name ?n}})) (?b :board/card {{:name \"Home\"}}) (?b :board/name ?n))
(rule (deduce (?b :board/other {{:name ?n}})) (?b :board/card {{:name ?n}}) (unless (?n = \"Home\")))
(rule (deduce (?b :board/set {{:all ?s}})) (?b :board/card {{:all ?s}}))
(view/html (?b :board/titled [:p ?n]) (?b :board/card {{:name ?n}}) (unless (?n = \"Gone\")))"
    ))
    .await?;
    assert_eq!(
        replica.rows("(select (?b :board/title ?n))").await?,
        [
            "(b:1 :board/title {:name \"Home\"})",
            "(b:2 :board/title {:name \"Away\"})"
        ]
    );
    assert_eq!(
        replica.rows("(select (?b :board/home ?n))").await?,
        ["(b:1 :board/home {:name \"Home\"})"]
    );
    assert_eq!(
        replica.rows("(select (?b :board/other ?n))").await?,
        ["(b:2 :board/other {:name \"Away\"})"]
    );
    assert_eq!(
        replica.rows("(select (?b :board/set ?s))").await?,
        [
            "(b:1 :board/set {:all #{1 3}})",
            "(b:2 :board/set {:all #{}})"
        ]
    );
    let mut page = replica.watch("(select (b:2 :board/titled ?v))")?;
    page.poll(&replica).await?;
    assert_eq!(page.value(), "{:html [:p \"Away\"]}");
    replica
        .write("(retract (b:2 :board/name \"Away\")) (assert (b:2 :board/name \"Gone\"))")
        .await?;
    page.poll(&replica).await?;
    assert_eq!(page.value(), "");
    replica
        .write("(retract (b:2 :board/name \"Gone\")) (assert (b:2 :board/name \"Back\"))")
        .await?;
    page.poll(&replica).await?;
    assert_eq!(page.value(), "{:html [:p \"Back\"]}");

    // Read to filter by, a gathered field is what the concept is stored as
    // holds: b:2 has no score.
    let filtered = Replica::open(&format!(
        "{SCORES}\n{READ}
(assert (b:2 :board/name \"Away\"))
(rule (deduce (?b :board/title {{:name ?n}})) (?b :board/card {{:name ?n :all ?a}}) (unless (?a = #{{}})))"
    ))
    .await?;
    assert_eq!(
        filtered.rows("(select (?b :board/title ?v))").await?,
        ["(b:1 :board/title {:name \"Home\"})"]
    );
    Ok(())
}

/// What a concept gathers in a field is read as any field is: by a rule
/// whose value places it, and by a view showing the count beside its
/// rows, `[:div [:p ?n] [:ul ... (distinct [:li ?x])]]`, where adding a score is
/// one `add` of its row and one `set` of the count
/// (`design/views/differential-subscriptions.md`, §3.6). A set placed in
/// markup, by the view's own `(distinct ?x)` or through the concept's
/// field, is refused at the check, `ShapeError::Unspread`: markup draws
/// no set as text.
#[dialog_common::test]
async fn it_reads_what_a_concept_gathers_in_a_rule_and_a_view() -> Result<()> {
    const GATHERED: &str = r#"
(concept :board/scores :the app.board/scores :as {:all any :n any})
(concept :board/all :the app.board/all :as {:all any})
(concept :board/counted :the app.board/counted :as {:html any})
(rule (deduce (?b :board/scores {:all (distinct ?x) :n (count ?x)}))
  (?b :board/name _) (?b :board/score* ?x))"#;
    let mut replica = Replica::open(&format!(
        "{SCORES}
{GATHERED}
(assert (b:2 :board/name \"Away\"))
(rule (deduce (?b :board/all {{:all ?s}})) (?b :board/scores {{:all ?s :n _}}))
(view/html (?b :board/counted [:div [:p ?n] [:ul ... (distinct [:li ?x])]])
  (?b :board/scores {{:all _ :n ?n}}) (?b :board/score* ?x))"
    ))
    .await?;
    assert_eq!(
        replica.rows("(select (?b :board/all ?v))").await?,
        [
            "(b:1 :board/all {:all #{1 3}})",
            "(b:2 :board/all {:all #{}})"
        ]
    );
    let mut page = replica.watch("(select (b:1 :board/counted ?v))")?;
    page.poll(&replica).await?;
    assert_eq!(page.value(), "{:html [:div [:p 2] [:ul [:li 1] [:li 3]]]}");
    replica.write("(assert (b:1 :board/score* 7))").await?;
    let edits = page.poll(&replica).await?;
    let said: Vec<String> = edits
        .iter()
        .flat_map(|edit| page.subscription.shaped.said(edit))
        .collect();
    assert_eq!(
        said.len(),
        2,
        "one add of the row and one set of the count: {said:?}"
    );
    assert!(
        said[0].starts_with("(add ") && said[1].starts_with("(set "),
        "{said:?}"
    );
    assert_eq!(
        page.value(),
        "{:html [:div [:p 3] [:ul [:li 1] [:li 3] [:li 7]]]}"
    );
    assert_eq!(
        replica.rows("(select (b:1 :board/counted ?v))").await?,
        [format!("(b:1 :board/counted {})", page.value())]
    );

    for markup in [
        "(view/html (?b :board/set [:p (distinct ?x)]) (?b :board/name _) (?b :board/score* ?x))",
        "(view/html (?b :board/set [:p ?s]) (?b :board/scores {:all ?s :n _}))",
    ] {
        let refused = refusal(&format!(
            "{SCORES}\n{GATHERED}\n(concept :board/set :the app.board/set :as {{:html any}})\n{markup}"
        ))?;
        assert!(
            matches!(&refused, Some(Error::Shape(ShapeError::Unspread(_)))),
            "{markup}: {refused:?}"
        );
    }
    Ok(())
}

/// A concept asked with some fields given and others asked
/// (`track-concept.md` C10, the maintainer 2026-12-13: "I expect to be
/// able to parametrize concept queries"): the premises bind every field,
/// and the asker narrows. Asked by a select, with the subject given or
/// not, with every field given (the subject or nothing), by another
/// concept's premise, by a view under subscription (a row enters and
/// leaves as its field starts and stops matching), and on a field that
/// gathers, `{:n 2}` of a `(count ?x)`.
#[dialog_common::test]
async fn it_answers_a_concept_asked_with_fields_given() -> Result<()> {
    let mut replica = Replica::open(&format!(
        "{SCORES}
(concept :todo/title :the app.todo/title :as text)
(concept :todo/status :the app.todo/status :as #[:todo :done])
(concept :todo/open :the app.todo/open :as {{:title text}})
(concept :todo/rows :the app.todo/rows :as {{:html any}})
(concept :board/scores :the app.board/scores :as {{:all any :n any}})
(concept :todo/item :the app.todo/item :as {{:status #[:done :todo] :title text}})
(rule (deduce (?t :todo/item {{:status ?s :title ?title}})) (?t :todo/title ?title) (?t :todo/status ?s))
(rule (deduce (?t :todo/open {{:title ?x}})) (?t :todo/item {{:status :todo :title ?x}}))
(view/html (?b :todo/rows [:ul ... (distinct [:li ?x])])
  (?b :board/name _) (?t :todo/item {{:status :todo :title ?x}}))
(rule (deduce (?b :board/scores {{:all (distinct ?x) :n (count ?x)}}))
  (?b :board/name _) (?b :board/score* ?x))
(assert (t:1 :todo/title \"a\" :todo/status :todo))
(assert (t:2 :todo/title \"b\" :todo/status :done))"
    ))
    .await?;
    let a = r#"(t:1 :todo/item {:status :todo :title "a"})"#;
    for (select, answers) in [
        (
            "(select (?todo :todo/item {:status :todo :title ?t}))",
            vec![a],
        ),
        ("(select (t:1 :todo/item {:status ?s :title ?t}))", vec![a]),
        (
            r#"(select (?todo :todo/item {:status :todo :title "a"}))"#,
            vec![a],
        ),
        (
            r#"(select (t:1 :todo/item {:status :todo :title "a"}))"#,
            vec![a],
        ),
        (
            r#"(select (t:2 :todo/item {:status :todo :title "b"}))"#,
            vec![],
        ),
        (
            "(select (?t :todo/open ?v))",
            vec![r#"(t:1 :todo/open {:title "a"})"#],
        ),
        (
            "(select (?b :board/scores {:all ?a :n 2}))",
            vec!["(b:1 :board/scores {:all #{1 3} :n 2})"],
        ),
        ("(select (?b :board/scores {:all ?a :n 5}))", vec![]),
    ] {
        assert_eq!(replica.rows(select).await?, answers, "{select}");
    }
    let mut rows = replica.watch("(select (b:1 :todo/rows ?v))")?;
    rows.poll(&replica).await?;
    assert_eq!(rows.value(), r#"{:html [:ul [:li "a"]]}"#);
    for (write, value) in [
        (
            "(assert (t:2 :todo/status :todo))",
            r#"{:html [:ul [:li "a"] [:li "b"]]}"#,
        ),
        (
            "(assert (t:1 :todo/status :done))",
            r#"{:html [:ul [:li "b"]]}"#,
        ),
    ] {
        replica.write(write).await?;
        rows.poll(&replica).await?;
        assert_eq!(rows.value(), value, "{write}");
    }
    Ok(())
}

/// Two definitions of one starred concept discriminated by a constant
/// in the head, `{:kind :draft …}` and `{:kind :published …}`: a read
/// giving the constant answers that alternative alone, by a select and
/// by another concept's premise, and a read leaving it free answers both
/// (`track-concept.md` C11 c, C12). The unstarred case elects before it
/// narrows today: a `{:kind :draft}` read of a subject whose newer card
/// is published answers nothing (reported, not pinned).
#[dialog_common::test]
async fn a_starred_concept_discriminated_by_a_head_constant_narrows_to_it() -> Result<()> {
    let mut replica = Replica::open(
        r#"
(concept :doc/draft :the app.doc/draft :as text)
(concept :doc/published :the app.doc/published :as text)
(concept :doc/card :the app.doc/card :as {:kind entity :title text})
(rule (deduce (?d :doc/card* {:kind :draft :title ?t})) (?d :doc/draft ?t))
(rule (deduce (?d :doc/card* {:kind :published :title ?t})) (?d :doc/published ?t))
(concept :doc/drafted :the app.doc/drafted :as {:title any})
(rule (deduce (?d :doc/drafted* {:title ?t})) (?d :doc/card* {:kind :draft :title ?t}))
(assert (d:4 :doc/draft "Draft4"))"#,
    )
    .await?;
    replica
        .write(r#"(assert (d:4 :doc/published "Pub4"))"#)
        .await?;
    let draft = r#"(d:4 :doc/card* {:kind :draft :title "Draft4"})"#;
    let published = r#"(d:4 :doc/card* {:kind :published :title "Pub4"})"#;
    for (select, answers) in [
        (
            "(select (?d :doc/card* {:kind :draft :title ?t}))",
            vec![draft],
        ),
        (
            "(select (?d :doc/card* {:kind :published :title ?t}))",
            vec![published],
        ),
        (
            "(select (?d :doc/card* {:kind ?k :title ?t}))",
            vec![draft, published],
        ),
        (
            "(select (?d :doc/drafted* {:title ?t}))",
            vec![r#"(d:4 :doc/drafted* {:title "Draft4"})"#],
        ),
    ] {
        assert_eq!(replica.rows(select).await?, answers, "{select}");
    }
    Ok(())
}

/// An unstarred concept discriminated by a head constant holds one
/// record a subject: its definitions are alternatives, one elected whole,
/// the newest, and every read sees that record, narrowed by what the read
/// gives (the maintainer, 2026-12-13; `design/notation-integration.md`,
/// A1). A subject whose draft card is older and whose published card is
/// newer answers nothing to a `{:kind :draft}` read, its published card
/// to a `{:kind :published}` read, and the published card alone to a
/// read leaving the kind free. Alternatives that must all be visible are
/// a starred relation
/// (`a_starred_concept_discriminated_by_a_head_constant_narrows_to_it`).
#[dialog_common::test]
async fn an_unstarred_concept_discriminated_by_a_head_constant_elects_then_narrows() -> Result<()> {
    let mut replica = Replica::open(
        r#"
(concept :doc/draft :the app.doc/draft :as text)
(concept :doc/published :the app.doc/published :as text)
(concept :doc/card :the app.doc/card :as {:kind entity :title text})
(rule (deduce (?d :doc/card {:kind :draft :title ?t})) (?d :doc/draft ?t))
(rule (deduce (?d :doc/card {:kind :published :title ?t})) (?d :doc/published ?t))
(assert (d:4 :doc/draft "Draft4"))"#,
    )
    .await?;
    replica
        .write(r#"(assert (d:4 :doc/published "Pub4"))"#)
        .await?;
    let published = r#"(d:4 :doc/card {:kind :published :title "Pub4"})"#;
    for (select, answers) in [
        (
            "(select (?d :doc/card {:kind :draft :title ?t}))",
            Vec::<&str>::new(),
        ),
        (
            "(select (?d :doc/card {:kind :published :title ?t}))",
            vec![published],
        ),
        (
            "(select (?d :doc/card {:kind ?k :title ?t}))",
            vec![published],
        ),
    ] {
        assert_eq!(replica.rows(select).await?, answers, "{select}");
    }
    Ok(())
}

/// A fold no field takes, `(sum ?x)`, `(avg ?x)`, `(count-distinct
/// ?x)` or `(collect ?x)`, in a concept's field is refused at the check as
/// `Error::Unfolded`, naming what a field takes: the set or the count of the
/// values, or one elected. Nothing is kept of it. A `(list ?x)` says no order,
/// and is refused with the list that says one.
#[dialog_common::test]
fn it_refuses_a_fold_no_field_takes_in_a_concepts_field() -> Result<()> {
    let folded = |word: &str| {
        refusal(&format!(
            "{SCORES}\n(concept :board/folded :the app.board/folded :as {{:n any}})
                       (rule (deduce (?b :board/folded {{:n ({word} ?x)}})) (?b :board/name _) (?b :board/score* ?x))"
        ))
    };
    let list = folded("list")?;
    assert!(
        matches!(&list, Some(Error::Shape(ShapeError::Unlisted(_)))),
        "{list:?}"
    );
    let message = list.map(|error| error.to_string()).unwrap_or_default();
    assert!(message.contains("(list ?x :by ?at)"), "{message}");
    for word in ["sum", "avg", "count-distinct", "collect"] {
        let refused = folded(word)?;
        assert!(
            matches!(&refused, Some(Error::Unfolded(fold)) if *fold == format!("({word} ?x)")),
            "{word}: {refused:?}"
        );
        let message = refused.map(|error| error.to_string()).unwrap_or_default();
        for named in ["(distinct ?x)", "(count ?x)", "(max ?x)", "(min ?x)"] {
            assert!(message.contains(named), "{word}: names {named}: {message}");
        }
    }
    Ok(())
}

/// A NaN a peer wrote among the values a concept's head gathers, past
/// the checked claim, is left out of the set: the set holds every other
/// value, never no set at all, and the count beside it counts every
/// value read.
#[dialog_common::test]
async fn it_gathers_every_other_value_beside_a_peers_nan() -> Result<()> {
    let replica = Replica::open(
        "(concept :board/name :the app.board/name :as text)
(concept :board/ratio :the app.board/ratio :as float)
(concept :board/ratios :the app.board/ratios :as {:all any :n any})
(assert (b:1 :board/name \"Home\"))
(assert (b:1 :board/ratio* 0.5))
(assert (b:1 :board/ratio* 1.5))
(rule (deduce (?b :board/ratios {:all (distinct ?x) :n (count ?x)}))
  (?b :board/name _) (?b :board/ratio* ?x))",
    )
    .await?;
    let select = "(select (?b :board/ratios ?v))";
    assert_eq!(
        replica.rows(select).await?,
        ["(b:1 :board/ratios {:all #{0.5 1.5} :n 2})"]
    );
    let statement = dialog_query::AttributeStatement {
        the: dialog_query::attribute::Relation::from(dialog_corpus::Relation::try_from(
            "app.board/ratio".to_string(),
        )?),
        of: "b:1".parse::<dialog_query::Entity>()?,
        is: dialog_query::Value::Float(f64::NAN),
        cardinality: Some(dialog_query::Cardinality::Many),
    };
    let mut changes = dialog_corpus::Changes::new();
    {
        use dialog_corpus::Statement as _;
        statement.assert(&mut changes);
    }
    dialog_repository::arrive(&replica.branch, &replica.operator, changes).await?;
    replica.branch.refresh(&replica.operator).await?;
    let rows = replica.rows(select).await?;
    assert!(
        matches!(rows.as_slice(), [row] if row.starts_with("(b:1 :board/ratios {:all #{0.5 1.5} :n ")),
        "the set keeps every other value: {rows:?}"
    );
    Ok(())
}

/// Two definitions of one concept whose heads give one member two types,
/// `{:v integer}` read of `:doc/n` and `{:v text}` read of `:doc/s`, are
/// both held, and each answers its rows: in one document, in two in either
/// order, and where a peer wrote one of them (#1295).
#[dialog_common::test]
async fn it_holds_definitions_typing_a_member_otherwise_in_any_document() -> Result<()> {
    const BASE: &str = "(concept :doc/n :the app.doc/n :as integer)
(concept :doc/s :the app.doc/s :as text)
(concept :doc/card :the app.doc/card :as {:v any})
(assert (d:1 :doc/n 3))
(assert (d:2 :doc/s \"x\"))";
    const ONE: &str = "(rule (deduce (?d :doc/card {:v ?v})) (?d :doc/n ?v))";
    const TWO: &str = "(rule (deduce (?d :doc/card {:v ?v})) (?d :doc/s ?v))";
    const BOTH: [&str; 2] = ["(d:1 :doc/card {:v 3})", "(d:2 :doc/card {:v \"x\"})"];
    let together = format!("{ONE}\n{TWO}");
    for documents in [vec![together.as_str()], vec![ONE, TWO], vec![TWO, ONE]] {
        let mut alone = Replica::open_many(&["a"], BASE).await?;
        let replica = alone.first_mut().context("a")?;
        for document in &documents {
            replica.write(document).await?;
        }
        let rows = replica.rows("(select (?d :doc/card ?c))").await?;
        assert_eq!(rows, BOTH, "{documents:?}");
    }

    let mut replicas = Replica::open_many(&["a", "b"], BASE).await?;
    let mut peer = replicas.pop().context("b")?;
    let mut local = replicas.pop().context("a")?;
    local.write(ONE).await?;
    assert_eq!(
        local.rows("(select (?d :doc/card ?c))").await?,
        ["(d:1 :doc/card {:v 3})"]
    );

    peer.write(TWO).await?;
    local.pull(&peer).await?;
    assert_eq!(local.rows("(select (?d :doc/card ?c))").await?, BOTH);
    Ok(())
}

/// What the primary holds of a one-valued claim, `t:1`'s, beside another
/// value in the session and in `memory:a`: a title, a rank and an entry
/// of a keyed relation.
const OVERRULED: &str = r#"
(concept :todo/title :the app.todo/title :as text)
(concept :todo/rank :the app.todo/rank :as integer)
(concept :rec/keyed :the app.rec.keyed :as {text text})
(concept :rec/keyed-many :the app.rec.keyed-many :as {text text})
(concept :rec/one :the app.rec/one :as {:a text :b text})
(concept :todo/shown :the app.todo/shown :as {:html any})
(concept :todo/kind :the app.todo/kind :as text)
(concept :todo/none :the app.todo/none :as text)
(concept :todo/poke :the app.todo/poke :as {:item text})
(concept :todo/seen :the app.todo/seen :as text)
"#;

/// The facts of [`OVERRULED`], `value` and `rank` in `layer`.
fn overruling(value: &str, rank: u32, layer: &str) -> String {
    format!(
        r#"(assert (t:1 :todo/title "{value}" :in {layer}))
           (assert (t:1 :todo/rank {rank} :in {layer}))
           (assert (t:1 :rec/keyed {{"k" "{value}"}} :in {layer}))
           (assert (t:1 :rec/keyed-many* {{"k" "{value}"}} :in {layer}))
           (assert (t:1 :rec/one {{:a "{value}" :b "b"}} :in {layer}))"#
    )
}

/// The reads of the primary that find `t:1` by what it holds there, with
/// the subject free.
const FINDS: [&str; 6] = [
    r#"(?t :todo/title "mine")"#,
    r#"(?t :todo/rank ?r) (?r < 5)"#,
    r#"(?t :rec/keyed {"k" ?x})"#,
    r#"(?t :rec/keyed {"k" "mine"})"#,
    r#"(?t :rec/keyed-many* {"k" "mine"})"#,
    r#"(?t :rec/one {:a "mine" :b _})"#,
];

/// A read of one layer finds a subject by what that layer holds, whatever
/// the session, a durable layer or both hold beside it: by a value
/// written out, a range, an entry of a keyed relation or a record's
/// member, under `unless`, and in a rule that writes what it finds. Each
/// was elected again across every layer, and gave no row where another
/// layer overruled the primary (#1260).
#[dialog_common::test]
async fn a_read_of_one_layer_finds_a_subject_by_what_that_layer_holds() -> Result<()> {
    let mut wrong = Vec::new();
    for over in [
        &[":session"][..],
        &["memory:a"],
        &[":session", "memory:a", "memory:b"],
    ] {
        for find in FINDS {
            let mut replica = Replica::open(&format!(
                r#"{OVERRULED}
                   (concept :todo/found :the app.todo/found :as {{:kind text}})
                   (rule (deduce (?t :todo/found {{:kind ?k}})) (?t :todo/kind ?k) {find})
                   (concept :todo/alone :the app.todo/alone :as {{:none (option text)}})
                   (rule (deduce (?t :todo/alone {{:none (option ?n)}})) {find} (?t :todo/none (option ?n)))
                   (concept :todo/without :the app.todo/without :as {{:x text}})
                   (rule (deduce (?t :todo/without* {{:x "y"}})) {find} (unless (?t :todo/none "no")))
                   (concept :todo/unfound :the app.todo/unfound :as {{:kind text}})
                   (rule (deduce (?t :todo/unfound {{:kind ?k}})) (?t :todo/kind ?k) (unless (?t :todo/title "mine")))
                   (rule (_ :todo/poke! {{:item ?i}}) @name :app.todo/seeing {find}
                     (assert (?t :todo/seen* ?i)))"#
            ))
            .await?;
            replica
                .write(r#"(assert (t:1 :todo/kind "todo")) (assert (t:2 :todo/kind "todo"))"#)
                .await?;
            replica.write(&overruling("mine", 3, ":memory")).await?;
            for layer in over {
                replica.write(&overruling("theirs", 9, layer)).await?;
            }
            replica.write(r#"(:todo/poke! {:item "found"})"#).await?;
            for (select, expected) in [
                (asking(find), "t:1"),
                (
                    asking(&format!("{find} (?t :todo/none (option ?n))")),
                    "t:1",
                ),
                (
                    asking(&format!(r#"{find} (unless (?t :todo/none "no"))"#)),
                    "t:1",
                ),
                (
                    "(select (?t :todo/alone {:none (option ?n)}))".to_string(),
                    "t:1",
                ),
                ("(select (?t :todo/without* {:x ?y}))".to_string(), "t:1"),
                ("(select (?t :todo/found {:kind ?k}))".to_string(), "t:1"),
                ("(select (?t :todo/unfound {:kind ?k}))".to_string(), "t:2"),
                ("(select (?t :todo/seen* ?x))".to_string(), "t:1"),
            ] {
                let rows = replica.rows(&select).await?;
                if rows.len() != 1 || !rows[0][1..].starts_with(&format!("{expected} ")) {
                    wrong.push(format!("{find} beside {over:?}: {select} answers {rows:?}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// A subscription that finds a subject by what the primary holds keeps it
/// as the session's own value comes, changes and goes, and one opened
/// beside the session's value finds it.
#[dialog_common::test]
async fn a_subscription_keeps_what_the_primary_holds_as_the_sessions_value_comes_and_goes()
-> Result<()> {
    for find in FINDS {
        let mut replica = Replica::open(&format!(
            r#"{OVERRULED}
               (view/html (b:1 :todo/shown [:ul ... (distinct [:li ?t])]) {find})"#
        ))
        .await?;
        replica.write(&overruling("mine", 3, ":memory")).await?;
        let mut watched = replica.watch("(select (b:1 :todo/shown ?v))")?;
        watched.poll(&replica).await?;
        let first = watched.value();
        assert!(first.contains("t:1"), "{find}: {first}");
        for (value, rank) in [("theirs", 9), ("others", 8)] {
            replica.write(&overruling(value, rank, ":session")).await?;
            watched.poll(&replica).await?;
            assert_eq!(
                watched.value(),
                first,
                "{find}, the session holding {value}"
            );
            let mut late = replica.watch("(select (b:1 :todo/shown ?v))")?;
            late.poll(&replica).await?;
            assert_eq!(late.value(), first, "{find}, opened beside {value}");
        }
        replica
            .write(&overruling("others", 8, ":session").replace("(assert", "(retract"))
            .await?;
        watched.poll(&replica).await?;
        assert_eq!(
            watched.value(),
            first,
            "{find}, the session holding nothing"
        );
    }
    Ok(())
}

/// A value a command carries in the channel is no rival of the primary's:
/// a rule reading the primary while such a command is heard finds the
/// subject by what the primary holds.
#[dialog_common::test]
async fn a_rule_finds_what_the_primary_holds_beside_a_value_in_the_channel() -> Result<()> {
    let mut wrong = Vec::new();
    for find in FINDS {
        let mut replica = Replica::open(&format!(
            r#"{OVERRULED}
               (rule (_ :todo/poke! {{:item ?i}}) @name :app.todo/seeing {find}
                 (assert (?t :todo/seen* ?i)))
               (rule (?t :todo/title! ?c) @name :app.todo/hearing
                 (assert (?t :todo/none ?c)))"#
        ))
        .await?;
        replica.write(&overruling("mine", 3, ":memory")).await?;
        let sent = overruling("theirs", 9, ":channel");
        replica
            .write(&format!(r#"{sent} (:todo/poke! {{:item "found"}})"#))
            .await?;
        let heard = replica.rows("(select (?t :todo/none ?c))").await?;
        assert_eq!(
            heard,
            [r#"(t:1 :todo/none "theirs")"#],
            "the channel's is heard"
        );
        let rows = replica.rows("(select (?t :todo/seen* ?x))").await?;
        if rows != [r#"(t:1 :todo/seen* "found")"#] {
            wrong.push(format!("{find}: {rows:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// A peer's rule that closes a cycle is set aside, and a live query says so at
/// the poll after it arrived, as a query asked anew does (#2119): also where no
/// fact matches, so that it never read the relation the rule concludes. The
/// rows are the same and are not told again. Taken back, the rule is no longer
/// named.
#[dialog_common::test]
async fn a_live_query_names_a_rule_set_aside_before_any_fact_matches() -> Result<()> {
    let reads = [
        "(select (?a :t/val* ?v))",
        "(select (?a :t/val ?v))",
        "(select (?a :t/val* ?v :in :memory))",
        "(select (?a :t/val* ?v :in memory:a))",
        "(select (x:1 :t/val* ?v))",
        "(select (?a :t/out* ?v))",
        "(select (?a :t/above* ?z))",
    ];
    for select in reads {
        let mut replica = Replica::open(
            "(concept :t/parent :the xyz.t/parent :as entity)
             (concept :t/above :the xyz.t/above :as entity)
             (concept :t/val :the xyz.t/val :as any)
             (concept :t/out :the xyz.t/out :as any)
             (rule (deduce (?a :t/val* ?v)) (?a :t/above ?b) (?b :t/val* ?v))
             (rule (deduce (?a :t/out* ?v)) (?a :t/val* ?v))",
        )
        .await?;
        let mut kept = Kept::open(&replica, select).await?;
        assert_eq!(kept.standing.left_out().len(), 0, "{select}");

        replica
            .receive("(rule (deduce (?a :t/above* ?z)) (?a :t/val ?z) (?z :t/parent* _))")
            .await?;
        let told = kept.standing.poll(&replica.operator).await?;
        assert!(told.is_none(), "{select}: no row moved: {told:?}");
        let (rows, warned) = replica.warned(select).await?;
        assert_eq!((rows.len(), warned.len()), (0, 1), "{select}: {warned:?}");
        let left = kept.standing.left_out();
        let [LeftOut::Rule { rule, .. }] = left.as_slice() else {
            bail!("{select}: the rule is left out: {left:?}");
        };

        replica.write(&format!("(uninstall {rule})")).await?;
        kept.poll(&replica).await?;
        let left = kept.standing.left_out();
        assert!(left.is_empty(), "{select}: {left:?}");
        assert_eq!(replica.warned(select).await?.1.len(), 0, "{select}");
    }
    Ok(())
}
