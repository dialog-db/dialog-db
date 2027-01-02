//! What tells a shape's rows apart is what the engine enforces when it
//! reads, never a declaration it does not
//! (`design/views/differential-subscriptions.md`, §3.1): a variable is
//! determined by a read the engine elects one value of, by a formula all
//! of whose inputs are determined, and by an equality; and whatever the
//! analysis concludes, data never makes a subscription fail.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context, Result, bail};
use dialog_notation::compiler::check;
use dialog_notation::live::Live;
use dialog_notation::view::leveled::Leveled;
use dialog_notation::view::mount::Mount;
use dialog_notation::view::shape::{ShapeError, Shaped, Subscription, ValueHost};
use dialog_notation::{Analyzer, Error, Step};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// The rule of `relation` `text` keeps as a shape.
fn shaped(text: &str, relation: &str) -> Result<Shaped> {
    let analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = check(&analyzer, text);
    let refused: Vec<String> = checked
        .refusals()
        .map(|diagnostic| diagnostic.message.clone())
        .collect();
    if !refused.is_empty() {
        bail!("{refused:?}");
    }
    checked
        .steps()
        .iter()
        .find_map(|step| match step {
            Step::Shaped(shaped) if shaped.name.ends_with(relation) => Some((**shaped).clone()),
            _ => None,
        })
        .with_context(|| format!("no shape of {relation}"))
}

/// The refusal `text` is checked to, where it is refused, and the steps
/// it was checked to otherwise.
fn refusal(text: &str) -> Result<(Option<Error>, usize)> {
    let analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = check(&analyzer, text);
    let refusal = checked
        .refusals()
        .find_map(|diagnostic| diagnostic.refusal.clone());
    Ok((refusal, checked.steps().len()))
}

/// A board's scores, many a board.
const SCORES: &str = r#"
(concept :board/name :the app.board/name :as text)
(concept :board/score :the app.board/score :as integer)
(concept :board/view :the app.board/view :as any)
(concept :board/page :the app.board/page :as {:html any})"#;

/// A formula given its inputs as a record determines its output only
/// once every input is determined. A sum of one of a board's many scores
/// is one of many values a board, so a root that shows it is refused at
/// the check, and nothing is kept.
#[dialog_common::test]
fn it_refuses_a_root_showing_a_formula_over_an_undetermined_input() -> Result<()> {
    let (refused, steps) = refusal(&format!(
        "{SCORES}
(rule (deduce (?b :board/page {{:html [:p ?s]}}))
  (?b :board/name _)
  (?b :board/score* ?x)
  ([?x 1] math-sum ?s))"
    ))?;
    assert!(
        matches!(&refused, Some(Error::Shape(ShapeError::Undetermined(hole))) if hole == "s"),
        "{refused:?}"
    );
    assert_eq!(steps, 0, "nothing is kept");
    Ok(())
}

/// In a repeat, a row that shows the same sum is told apart by the sum, so two
/// scores of one sum are one row; a row that shows its score too is one of the
/// score, which determines the sum.
#[dialog_common::test]
fn it_tells_rows_apart_by_the_answer_of_a_formula_they_show() -> Result<()> {
    for (row, told) in [("{:sum ?s}", "s"), ("{:sum ?s :of ?x}", "x")] {
        let shaped = shaped(
            &format!(
                "{SCORES}
(rule (deduce (?b :board/view {{:name ?n :sums [... (distinct {row})]}}))
  (?b :board/name ?n)
  (?b :board/score* ?x)
  ([?x 1] math-sum ?s))"
            ),
            "board/view",
        )?;
        assert_eq!(shaped.parts[1].identity, [told], "{row}");
    }
    Ok(())
}

/// Two scores of one board are two rows of the repeat, and a third that
/// sums to what another does is a row of its own too.
#[dialog_common::test]
async fn it_keeps_a_row_for_each_score_a_formula_sums() -> Result<()> {
    let notebook_text = format!(
        "{SCORES}
(rule (deduce (?b :board/view {{:name ?n :sums [... (distinct {{:sum ?s}})]}}))
  (?b :board/name ?n)
  (?b :board/score* ?x)
  ([?x 1] math-sum ?s))"
    );
    let mut notebook = Notebook::open().await?;
    notebook.submit(&notebook_text).await?;
    notebook
        .submit(
            r#"(assert (b:1 :board/name "Home"))
               (assert (b:1 :board/score* 1))
               (assert (b:1 :board/score* 2))"#,
        )
        .await?;
    let (rows, diagnostics) = notebook.submit("(select (b:1 :board/view ?v))").await?;
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    assert_eq!(
        rows,
        [r#"(b:1 :board/view {:name "Home" :sums [{:sum 2} {:sum 3}]})"#]
    );
    Ok(())
}

/// Titles kept in layers, one a todo in each layer.
const LAYERED: &str = r#"
(concept :todo/title :the app.todo/title :as text)
(concept :todo/view :the app.todo/view :as {:html any})"#;

/// A cardinality-one read `:in` a layer a variable nothing else binds
/// reads one value a layer, many a subject (R45): a root that shows it in
/// one place is refused at the check, `ShapeError::Undetermined`, and
/// nothing is kept; a repeat that holds a set of them is accepted.
#[dialog_common::test]
fn it_holds_a_read_in_a_layer_nothing_binds_to_many() -> Result<()> {
    let (refused, steps) = refusal(&format!(
        "{LAYERED}\n(rule (deduce (?t :todo/view {{:html [:p ?title]}}))
  (?t :todo/title ?title :in ?layer))"
    ))?;
    assert!(
        matches!(&refused, Some(Error::Shape(ShapeError::Undetermined(hole))) if hole == "title"),
        "{refused:?}"
    );
    assert_eq!(steps, 0, "nothing is kept");
    let (refused, _) = refusal(&format!(
        "{LAYERED}
(concept :list/todo :the app.list/todo :as entity)
(concept :list/view :the app.list/view :as any)
(concept :list/name :the app.list/name :as text)
(rule (deduce (?l :list/view {{:titles [... (distinct {{:title ?title}})]}}))
  (?l :list/name _)
  (?l :list/todo* ?t)
  (?t :todo/title ?title :in ?layer))"
    ))?;
    assert!(refused.is_none(), "{refused:?}");
    Ok(())
}

/// A read whose subject is blank ranges over every subject: it fixes
/// nothing, and a root that shows what it reads is refused.
#[dialog_common::test]
fn it_refuses_a_root_showing_a_read_of_a_blank_subject() -> Result<()> {
    let (refused, steps) = refusal(&format!(
        "{LAYERED}
(concept :list/name :the app.list/name :as text)
(concept :list/view :the app.list/view :as {{:html any}})
(rule (deduce (?l :list/view {{:html [:p ?n ?title]}}))
  (?l :list/name ?n)
  (_ :todo/title ?title))"
    ))?;
    assert!(
        matches!(&refused, Some(Error::Shape(ShapeError::Undetermined(hole))) if hole == "title"),
        "{refused:?}"
    );
    assert_eq!(steps, 0, "nothing is kept");
    Ok(())
}

/// An equality determines one side from the other: a todo shown beside a
/// copy of its title is told apart by the todo, so a rename is a `set`.
#[dialog_common::test]
fn it_determines_one_side_of_an_equality_from_the_other() -> Result<()> {
    let shaped = shaped(
        "(concept :todo/title :the app.todo/title :as text)
(concept :list/todo :the app.list/todo :as entity)
(concept :list/name :the app.list/name :as text)
(concept :list/view :the app.list/view :as any)
(rule (deduce (?l :list/view {:titles [... (distinct {:title ?b :todo ?t})]}))
  (?l :list/name _)
  (?l :list/todo* ?t)
  (?t :todo/title ?a)
  (?b = ?a))",
        "list/view",
    )?;
    assert_eq!(shaped.parts[1].identity, ["t"]);
    Ok(())
}

/// A starred claim of a record holds many values a subject: a root that
/// shows its value is refused. The same claim written `:cardinality
/// :many` with no star is refused where it is declared (`star.rs`).
#[dialog_common::test]
fn it_refuses_a_root_showing_a_starred_record() -> Result<()> {
    let (refused, steps) = refusal(
        "(concept :chat/channels :the app.chat/channels :as {:name text})
(concept :chat/view :the app.chat/view :as {:html any})
(concept :chat/title :the app.chat/title :as text)
(rule (deduce (?c :chat/view {:html [:p ?t ?n]}))
  (?c :chat/title ?t)
  (?c :chat/channels* {:name ?n}))",
    )?;
    assert!(
        matches!(&refused, Some(Error::Shape(ShapeError::Undetermined(hole))) if hole == "n"),
        "{refused:?}"
    );
    assert_eq!(steps, 0, "nothing is kept");
    Ok(())
}

/// The spec's A1 (`design/notation-integration.md`, §3): two definitions
/// of an unstarred concept, no sentinel. Each body contributes a
/// candidate, and a read elects one whole card by the ordinary election:
/// the newer, whichever definition gives it and in whichever order they
/// were installed; with the winner's support retracted, the other.
#[dialog_common::test]
async fn it_elects_one_card_across_two_definitions_of_an_unstarred_concept() -> Result<()> {
    const CLAIMS: &str = r#"
(concept :doc/imported-title :the app.doc/imported-title :as text)
(concept :doc/edited-title :the app.doc/edited-title :as text)"#;
    const IMPORTED: &str = "(concept :doc/card :the app.doc/card :as {:title text})
                            (rule (deduce (?d :doc/card {:title ?t})) (?d :doc/imported-title ?t))";
    const EDITED: &str = "(concept :doc/card :the app.doc/card :as {:title text})
                          (rule (deduce (?d :doc/card {:title ?t})) (?d :doc/edited-title ?t))";
    for (first, second) in [(IMPORTED, EDITED), (EDITED, IMPORTED)] {
        let mut notebook = Notebook::open().await?;
        notebook
            .submit(&format!("{CLAIMS}\n{first}\n{second}"))
            .await?;
        notebook
            .submit(r#"(assert (doc:1 :doc/imported-title "A"))"#)
            .await?;
        notebook
            .submit(r#"(assert (doc:1 :doc/edited-title "B"))"#)
            .await?;
        let (rows, _) = notebook
            .submit("(select (doc:1 :doc/card {:title ?t}))")
            .await?;
        assert_eq!(rows.len(), 1, "one card: {rows:?}");
        assert!(rows[0].contains("\"B\""), "the newer: {rows:?}");
        notebook
            .submit(r#"(retract (doc:1 :doc/edited-title "B"))"#)
            .await?;
        let (rows, _) = notebook
            .submit("(select (doc:1 :doc/card {:title ?t}))")
            .await?;
        assert_eq!(rows.len(), 1, "one card: {rows:?}");
        assert!(rows[0].contains("\"A\""), "the other, revealed: {rows:?}");
    }
    Ok(())
}

/// Lists of todos, each at a key of the list's keyed collection.
const LISTED: &str = r#"
(concept :list/name :the app.list/name :as text)
(concept :list/item :the app.list.item :as {text entity})
(concept :todo/title :the app.todo/title :as text)
(concept :list/view :the app.list/view :as any)
(rule (deduce (?l :list/view {:name ?n :items (list {:title ?title} :by ?k)}))
  (?l :list/name ?n)
  (?l :list/item {?k ?t})
  (?t :todo/title ?title))"#;

/// The value of `list:1` a subscription of `notebook`'s list view folds
/// its first frame to.
async fn folded(notebook: &Notebook) -> Result<String> {
    let analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = check(
        &analyzer,
        &format!("{LISTED}\n(select (list:1 :list/view ?v))"),
    );
    let subscription: Subscription = Subscription::edits(&analyzer, &checked)?
        .into_iter()
        .next()
        .context("a subscription")?;
    let mut leveled = Live::new(notebook.branch.clone()).watch(&subscription)?;
    let mut mount = Mount::new(leveled.chains().to_vec())?;
    let mut host = subscription.shaped.host();
    host.apply(&mount.apply(leveled.poll(&notebook.operator).await?)?)?;
    Ok(host
        .value()
        .map(|value| value.to_string())
        .unwrap_or_default())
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

/// Two replicas move one todo from its key to two different keys at
/// once, as two people raising and lowering one layer do; once each has
/// the other's, the todo is under two keys of the list. The subscription
/// keeps working on both: the todo is a row at each of its keys, the same on
/// both replicas.
#[dialog_common::test]
async fn it_stands_a_member_at_each_of_two_keys() -> Result<()> {
    let mut opened = Notebook::open_branches(&["here", "there"])
        .await?
        .into_iter();
    let (Some(mut here), Some(mut there)) = (opened.next(), opened.next()) else {
        bail!("two branches");
    };
    for replica in [&mut here, &mut there] {
        replica.submit(LISTED).await?;
    }
    here.submit(
        r#"(assert (list:1 :list/name "Errands"))
           (assert (list:1 :list/item {"b" todo:1}))
           (assert (list:1 :list/item {"c" todo:2}))
           (assert (todo:1 :todo/title "Milk"))
           (assert (todo:2 :todo/title "Eggs"))"#,
    )
    .await?;
    pull(&mut there, &here).await?;
    here.submit(
        r#"(retract (list:1 :list/item {"b" todo:1}))
           (assert (list:1 :list/item {"a" todo:1}))"#,
    )
    .await?;
    there
        .submit(
            r#"(retract (list:1 :list/item {"b" todo:1}))
               (assert (list:1 :list/item {"d" todo:1}))"#,
        )
        .await?;
    pull(&mut here, &there).await?;
    pull(&mut there, &here).await?;
    let (on_here, on_there) = (folded(&here).await?, folded(&there).await?);
    assert_eq!(on_here, on_there, "one value on both replicas");
    assert_eq!(
        on_here, r#"{:name "Errands" :items [{:title "Milk"} {:title "Eggs"} {:title "Milk"}]}"#,
        "Milk at \"a\" and at \"d\", and Eggs at \"c\" between them"
    );
    Ok(())
}

/// A page that shows the key of each entry's entity, kept as facts change.
struct Keyed {
    view: String,
    leveled: Leveled,
    mount: Mount,
    host: ValueHost,
}

impl Keyed {
    async fn open(notebook: &Notebook, view: &str) -> Result<Self> {
        let analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
        let checked = check(
            &analyzer,
            &format!(
                "{LISTED} (concept :list/keys :the app.list/keys :as any)
                 (rule (deduce (?l :list/keys {{:rows [{view}) (?l :list/name _))
                 (select (list:1 :list/keys ?v))"
            ),
        );
        let subscription: Subscription = Subscription::edits(&analyzer, &checked)?
            .into_iter()
            .next()
            .with_context(|| format!("{view}: {:?}", checked.refusals().collect::<Vec<_>>()))?;
        let leveled = Live::new(notebook.branch.clone()).watch(&subscription)?;
        let mut keyed = Self {
            view: view.to_string(),
            mount: Mount::new(leveled.chains().to_vec())?,
            host: subscription.shaped.host(),
            leveled,
        };
        keyed.poll(notebook).await?;
        Ok(keyed)
    }

    async fn poll(&mut self, notebook: &Notebook) -> Result<String> {
        let changes = self.leveled.poll(&notebook.operator).await?;
        self.host.apply(&self.mount.apply(changes)?)?;
        Ok(self
            .host
            .value()
            .map(|value| value.to_string())
            .unwrap_or_default())
    }

    /// What it shows, which is what a page opened now shows.
    async fn shown(&mut self, notebook: &Notebook) -> Result<String> {
        let live = self.poll(notebook).await?;
        let anew = Self::open(notebook, &self.view)
            .await?
            .poll(notebook)
            .await?;
        assert_eq!(live, anew, "{}", self.view);
        Ok(live)
    }
}

/// An entity under two keys shows the least of them in a set and in a row
/// inside another, and a keyed list has it at each, whichever was written first and on both
/// of two replicas that wrote one each; and the least of what is left when
/// that one goes. In a set it was the greatest (#1561).
#[dialog_common::test]
async fn it_shows_the_least_key_of_a_member_under_two_in_a_set() -> Result<()> {
    let set = "... (distinct {:of ?t :key ?k})]})) (?l :list/item {?k ?t}";
    let keyed = "... (list {:of ?t :key ?k} :by ?k)]})) (?l :list/item {?k ?t}";
    let inside = "... (distinct {:name ?n :in [... (distinct {:of ?t :key ?k})]})]}))
        (?l :list/item {?k ?t}) (?t :todo/title ?n";
    for [first, second] in [["a", "b"], ["b", "a"]] {
        let mut opened = Notebook::open_branches(&["here", "there"])
            .await?
            .into_iter();
        let (Some(mut here), Some(mut there)) = (opened.next(), opened.next()) else {
            bail!("two branches");
        };
        for replica in [&mut here, &mut there] {
            replica.submit(LISTED).await?;
        }
        here.submit(&format!(
            r#"(assert (list:1 :list/name "Errands")) (assert (todo:1 :todo/title "Milk"))
               (assert (list:1 :list/item {{"{first}" todo:1}}))"#
        ))
        .await?;
        let mut views = Vec::new();
        for replica in [&here, &there] {
            for view in [set, keyed, inside] {
                views.push(Keyed::open(replica, view).await?);
            }
        }
        there
            .submit(&format!(
                r#"(assert (list:1 :list/item {{"{second}" todo:1}}))"#
            ))
            .await?;
        pull(&mut there, &here).await?;
        pull(&mut here, &there).await?;
        for (at, view) in views.iter_mut().enumerate() {
            let replica = if at < 3 { &here } else { &there };
            let shown = view.shown(replica).await?;
            assert!(shown.contains(r#":key "a""#), "{}: {shown}", view.view);
            let twice = view.view == keyed;
            assert_eq!(
                shown.contains(r#":key "b""#),
                twice,
                "{}: {shown}",
                view.view
            );
        }
        here.submit(r#"(retract (list:1 :list/item {"a" todo:1}))"#)
            .await?;
        for view in &mut views[..3] {
            let shown = view.shown(&here).await?;
            assert!(shown.contains(r#":key "b""#), "{}: {shown}", view.view);
        }
    }
    Ok(())
}

/// One value stored under two keys of one collection by one writer is a row
/// at each of them too.
#[dialog_common::test]
async fn it_stands_a_member_written_under_two_keys_at_each() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(LISTED).await?;
    notebook
        .submit(
            r#"(assert (list:1 :list/name "Errands"))
               (assert (list:1 :list/item {"z" todo:1}))
               (assert (list:1 :list/item {"c" todo:2}))
               (assert (list:1 :list/item {"a" todo:1}))
               (assert (todo:1 :todo/title "Milk"))
               (assert (todo:2 :todo/title "Eggs"))"#,
        )
        .await?;
    assert_eq!(
        folded(&notebook).await?,
        r#"{:name "Errands" :items [{:title "Milk"} {:title "Eggs"} {:title "Milk"}]}"#
    );
    Ok(())
}

/// The spec's A2, a ranked sentinel in a concept's head, is not built:
/// its spelling is refused at the check, so nothing accepts a head whose
/// election would not run (`design/notation-integration.md`, §6,
/// 2026-12-13).
#[dialog_common::test]
fn it_refuses_a_ranked_sentinel_it_does_not_elect_by() -> Result<()> {
    let (refused, steps) = refusal(
        "(concept :doc/local-card :the app.doc/local-card :as {:state #[:draft :published] :title text})
(concept :doc/card :the app.doc/card :as {:state any :title text})
(rule (deduce (?d :doc/card {:state (#[:draft :published] ?state) :title ?t}))
  (?d :doc/local-card {:state ?state :title ?t}))",
    )?;
    assert!(
        matches!(&refused, Some(Error::Unbuilt(_, what)) if what.contains("ranked")),
        "{refused:?}"
    );
    assert_eq!(steps, 0, "nothing is kept");
    Ok(())
}

/// No implicit winner within one definition, for any rule head, not only
/// a view's (the maintainer, 2026-12-13): a concept of one value a board
/// that sums one of its many scores would give one board several
/// candidates, and is refused at the check, naming the remedies.
#[dialog_common::test]
fn it_refuses_a_concept_head_one_definition_gives_several_candidates() -> Result<()> {
    let (refused, steps) = refusal(&format!(
        "{SCORES}
(concept :board/total :the app.board/total :as {{:sum any}})
(rule (deduce (?b :board/total {{:sum ?s}}))
  (?b :board/score* ?x)
  ([?x 1] math-sum ?s))"
    ))?;
    assert!(
        matches!(&refused, Some(Error::Shape(ShapeError::Undetermined(hole))) if hole == "s"),
        "{refused:?}"
    );
    assert!(
        refused.is_some_and(|error| error.to_string().contains("(max ?s)")),
        "the refusal names an election"
    );
    assert_eq!(steps, 0, "nothing is kept");
    Ok(())
}

/// A site's parameters, a keyed collection with no star: one member a
/// key.
const PARAMS: &str = r#"
(concept :site/param :the app.site.param :as {keyword any})
(concept :item/title :the app.item/title :as text)
(concept :site/page :the app.site/page :as {:html any})"#;

/// One entry of a keyed collection with no star, its key a constant,
/// `(?s :site/param {:list ?l})`, is the attribute of that key, which
/// holds one member a subject: it determines `?l` from `?s`, so the root
/// may show what `?l` reaches, and a change of the member is a `set` of
/// the root's holes. An entry whose key is a variable is a collection of
/// every entry and determines nothing: the same root is refused,
/// `Undetermined`, nothing kept.
#[dialog_common::test]
async fn it_determines_the_member_of_one_entry_of_an_unstarred_collection() -> Result<()> {
    const PAGE: &str = "(view/html (?s :site/page ?h)
  (?s :site/param {:list ?l})
  (?l :item/title ?t)
  (?h = [:main ?t]))";
    let shaped = shaped(&format!("{PARAMS}\n{PAGE}"), "site/page")?;
    assert_eq!(shaped.parts[0].identity, ["s"]);
    let (refused, steps) = refusal(&format!(
        "{PARAMS}\n{}",
        PAGE.replace("{:list ?l}", "{?k ?l}")
    ))?;
    assert!(
        matches!(&refused, Some(Error::Shape(ShapeError::Undetermined(hole))) if hole == "t"),
        "{refused:?}"
    );
    assert_eq!(steps, 0, "nothing is kept");

    let mut notebook = Notebook::open().await?;
    let (_, said) = notebook
        .submit(&format!(
            "{PARAMS}\n{PAGE}
(assert (item:1 :item/title \"One\"))
(assert (item:2 :item/title \"Two\"))
(assert (site:1 :site/param {{:list item:1}}))"
        ))
        .await?;
    assert!(said.is_empty(), "{said:?}");
    let (rows, _) = notebook
        .submit("(select (site:1 :site/page {:html ?h}))")
        .await?;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert!(rows[0].contains("\"One\""), "{rows:?}");
    notebook
        .submit("(assert (site:1 :site/param {:list item:2}))")
        .await?;
    let (rows, _) = notebook
        .submit("(select (site:1 :site/page {:html ?h}))")
        .await?;
    assert_eq!(rows.len(), 1, "one page a site: {rows:?}");
    assert!(rows[0].contains("\"Two\""), "the member now: {rows:?}");
    Ok(())
}

/// A collection of one value a key, one of many, and what they are read
/// along.
const COPIED: &str = r#"
(concept :k/s :the app.k.s :as {text integer})
(concept :k/m :the app.k.m :as {text integer})
(concept :k/up :the app.k/up :as entity)
(concept :k/ups :the app.k/ups :as entity)
(concept :k/n :the app.k/n :as integer)
(concept :k/one :the app.k/one :as integer)
(concept :k/which :the app.k/which :as text)"#;

/// The key of the entry a head concludes is given with its subject: a rule
/// that copies every entry of a collection of one value a key gives each
/// entry one value, and is taken as the rule of one entry is. Each entry is
/// copied at its own key, and follows its source.
#[dialog_common::test]
async fn it_takes_a_rule_that_copies_every_entry_of_an_unstarred_collection() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let (_, said) = notebook
        .submit(&format!(
            r#"{COPIED}
(rule (deduce (?p :k/s {{?k ?t}})) (?p :k/up ?u) (?u :k/s {{?k ?t}}))
(assert (n:1 :k/s {{"a" 1}}))
(assert (n:1 :k/s {{"b" 2}}))
(assert (n:2 :k/up n:1))
(assert (n:3 :k/up n:2))"#
        ))
        .await?;
    assert!(said.is_empty(), "{said:?}");
    let read = "(select (n:3 :k/s {?k ?t}))";
    let (mut rows, _) = notebook.submit(read).await?;
    rows.sort();
    assert_eq!(rows.len(), 2, "one value a key: {rows:?}");
    assert!(rows[0].contains("\"a\" 1"), "{rows:?}");
    assert!(rows[1].contains("\"b\" 2"), "{rows:?}");
    notebook.submit(r#"(assert (n:1 :k/s {"a" 3}))"#).await?;
    let (mut rows, _) = notebook.submit(read).await?;
    rows.sort();
    assert_eq!(rows.len(), 2, "one value a key: {rows:?}");
    assert!(rows[0].contains("\"a\" 3"), "the value now: {rows:?}");
    Ok(())
}

/// An entry whose key does not determine its value is refused, and the
/// message speaks of the entry: a source of many values a key, a key the
/// head does not write, a subject with several sources, a value of its own.
#[dialog_common::test]
fn it_refuses_an_entry_its_key_does_not_determine() -> Result<()> {
    for rule in [
        "(rule (deduce (?p :k/s {?k ?t})) (?p :k/m* {?k ?t}))",
        "(rule (deduce (?p :k/s {?k ?t})) (?p :k/s {?k _}) (?p :k/up ?u) (?u :k/s {?j ?t}))",
        "(rule (deduce (?p :k/s {\"a\" ?t})) (?p :k/up ?u) (?u :k/s {?k ?t}))",
        "(rule (deduce (?p :k/s {?k ?t})) (?p :k/ups* ?u) (?u :k/s {?k ?t}))",
        "(rule (deduce (?p :k/s {?k ?t})) (?p :k/up ?u) (?u :k/s {?k _}) (?u :k/n* ?t))",
    ] {
        let (refused, steps) = refusal(&format!("{COPIED}\n{rule}"))?;
        assert!(
            matches!(
                &refused,
                Some(Error::Shape(ShapeError::UndeterminedEntry(hole))) if hole == "t"
            ),
            "{rule}: {refused:?}"
        );
        assert_eq!(steps, 0, "nothing is kept of {rule}");
    }
    Ok(())
}

/// A relation of one value may read an entry at a key its subject
/// determines: the entry holds one value there.
#[dialog_common::test]
async fn it_takes_one_value_of_an_entry_whose_key_the_subject_determines() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let (_, said) = notebook
        .submit(&format!(
            r#"{COPIED}
(rule (deduce (?p :k/one ?t)) (?p :k/which ?k) (?p :k/s {{?k ?t}}))
(assert (n:1 :k/s {{"a" 1}}))
(assert (n:1 :k/s {{"b" 2}}))
(assert (n:1 :k/which "b"))"#
        ))
        .await?;
    assert!(said.is_empty(), "{said:?}");
    let (rows, _) = notebook.submit("(select (n:1 :k/one ?t))").await?;
    assert_eq!(rows, ["(n:1 :k/one 2)"]);
    Ok(())
}

/// Each remedy `ShapeError::UndeterminedEntry` names is accepted where the
/// message is raised, and runs. What an entry does not take, an election or
/// an aggregate in its place, is named for a plain relation alone.
#[dialog_common::test]
async fn the_remedies_an_undetermined_entry_names_are_accepted_and_run() -> Result<()> {
    const COUNTED: &str = "(concept :k/count :the app.k/count :as integer)
(rule (deduce (?p :k/count (count ?t))) (?p :k/n* _) (?p :k/n* ?t))";
    const GATHERED: &str = "(concept :k/all :the app.k/all :as any)
(concept :k/sets :the app.k.sets :as {text any})
(rule (deduce (?p :k/all (distinct ?t))) (?p :k/n* _) (?p :k/n* ?t))";
    // What is refused, what the message names, and the rule that takes it,
    // with what that answers of `n:1`.
    let remedies = [
        (
            "(rule (deduce (?p :k/s {?k ?t})) (?p :k/m* {?k ?t}))",
            "the collection with a star",
            "",
            "(rule (deduce (?p :k/s* {?k ?t})) (?p :k/m* {?k ?t}))",
            r#"(n:1 :k/s {"w" 6})"#,
        ),
        (
            "(rule (deduce (?p :k/s {?k ?t})) (?p :k/which ?k) (?p :k/n* ?t))",
            "a relation named with no `*`",
            "",
            "(rule (deduce (?p :k/s {?k ?t})) (?p :k/which ?k) (?p :k/n ?t))",
            r#"(n:1 :k/s {"w" 7})"#,
        ),
        (
            "(rule (deduce (?p :k/s {?k ?t})) (?p :k/m* {?k ?t}))",
            "a collection named with no `*`, at the key the head writes",
            "",
            "(rule (deduce (?p :k/s {?k ?t})) (?p :k/m {?k ?t}))",
            r#"(n:1 :k/s {"w" 6})"#,
        ),
        (
            "(rule (deduce (?p :k/s {?k ?t})) (?p :k/which ?k) (?p :k/n* ?t))",
            "`(max ?t)`",
            "",
            "(rule (deduce (?p :k/s {?k ?t})) (?p :k/which ?k) (?p :k/n* ?t-each) (?t = (max ?t-each)))",
            r#"(n:1 :k/s {"w" 9})"#,
        ),
        (
            "(rule (deduce (?p :k/s {?k ?t})) (?p :k/which ?k) (?p :k/n* ?t))",
            "`(min ?t)`",
            "",
            "(rule (deduce (?p :k/s {?k ?t})) (?p :k/which ?k) (?p :k/n* ?t-each) (?t = (min ?t-each)))",
            r#"(n:1 :k/s {"w" 7})"#,
        ),
        (
            "(rule (deduce (?p :k/s {?k ?t})) (?p :k/which ?k) (?p :k/n* ?t))",
            "`(count ?t)`",
            COUNTED,
            "(rule (deduce (?p :k/s {?k ?c})) (?p :k/which ?k) (?p :k/count ?c))",
            r#"(n:1 :k/s {"w" 2})"#,
        ),
        (
            "(rule (deduce (?p :k/s {?k ?t})) (?p :k/which ?k) (?p :k/n* ?t))",
            "`(distinct ?t)`",
            GATHERED,
            "(rule (deduce (?p :k/sets {?k ?c})) (?p :k/which ?k) (?p :k/all ?c))",
            r#"(n:1 :k/sets {"w" #{7 9}})"#,
        ),
        (
            "(rule (deduce (?p :k/s {?k ?t})) (?p :k/which ?k) (?p :k/one ?t :in ?l))",
            "`:in :session`",
            "",
            "(rule (deduce (?p :k/s {?k ?t})) (?p :k/which ?k) (?p :k/one ?t :in :session))",
            r#"(n:1 :k/s {"w" 5})"#,
        ),
    ];
    for (rule, named, first, instead, row) in remedies {
        let (refused, _) = refusal(&format!("{COPIED}\n{rule}"))?;
        let Some(error @ Error::Shape(ShapeError::UndeterminedEntry(_))) = refused else {
            bail!("{rule}: {refused:?}");
        };
        let message = error.to_string();
        assert!(message.contains(named), "{named}: {message}");
        let mut notebook = Notebook::open().await?;
        let (_, said) = notebook
            .submit(&format!(
                r#"{COPIED}
{first}
{instead}
(assert (n:1 :k/which "w"))
(assert (n:1 :k/one 5))
(assert (n:1 :k/one 5 :in :session))
(assert (n:1 :k/m* {{"w" 6}}))
(assert (n:1 :k/n* 9))"#
            ))
            .await?;
        assert!(said.is_empty(), "{instead}: {said:?}");
        notebook.submit("(assert (n:1 :k/n* 7))").await?;
        let read = match first == GATHERED {
            true => "(select (n:1 :k/sets {?k ?t}))",
            false => "(select (n:1 :k/s {?k ?t}))",
        };
        let (rows, _) = notebook.submit(read).await?;
        assert_eq!(rows, [row], "{instead}");
    }
    // An entry takes neither, so the message does not send its reader there.
    for word in ["max", "min", "count", "distinct"] {
        for refused in [
            format!("(rule (deduce (?p :k/s {{?k ({word} ?t)}})) (?p :k/m* {{?k ?t}}))"),
            format!("(rule (deduce (?p :k/s {{?k ?t}})) (?p :k/m* {{?k ({word} ?t)}}))"),
        ] {
            let (error, _) = refusal(&format!("{COPIED}\n{refused}"))?;
            assert!(error.is_some(), "{refused} is taken now: name it");
        }
    }
    Ok(())
}
